package store_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/bucket/mem"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

// copies is a bucket and an index in which every repository holds the packs of repo under keys of its own. It calls
// wait with the name of the read in each range read and keeps the most reads ahead that each repository had at work: the
// caller of a stream reads its first blob itself, at the same time as the first window.
type copies struct {
	bucket.Store
	store.PackIndex
	wait func(ctx context.Context, read string)

	mu        sync.Mutex
	now, most map[string]int
}

func (c *copies) Manifest(ctx context.Context, _ string) (meta.Manifest, error) {
	return c.PackIndex.Manifest(ctx, repo.String())
}

func (c *copies) Get(ctx context.Context, key string) ([]byte, error) {
	return c.GetRange(ctx, key, 0, -1)
}

func (c *copies) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	part := strings.SplitN(key, "/", 4)
	name, _ := base64.RawURLEncoding.DecodeString(part[2])
	if bucket.Ahead(ctx) {
		c.mu.Lock()
		c.now[string(name)]++
		c.most[string(name)] = max(c.most[string(name)], c.now[string(name)])
		c.mu.Unlock()
		defer func() {
			c.mu.Lock()
			defer c.mu.Unlock()
			c.now[string(name)]--
		}()
	}
	c.wait(ctx, fmt.Sprint(key, off))
	part[2] = base64.RawURLEncoding.EncodeToString([]byte(repo.Path))
	return c.Store.GetRange(ctx, strings.Join(part, "/"), off, n)
}

func (c *copies) mostOf(r store.Repo) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.most[r.Path]
}

func copyOf(name string, i int) store.Repo {
	return store.Repo{Prefix: repo.Prefix, Path: fmt.Sprintf("%s%d", name, i)}
}

func copiesOf(t *testing.T, objs []gitpack.Object) *copies {
	w := newWorld(t)
	if _, err := w.svc.PutObjects(t.Context(), repo, objs); err != nil {
		t.Fatal(err)
	}
	w.svc.WaitKept()
	return &copies{Store: w.mem, PackIndex: w.meta, now: map[string]int{}, most: map[string]int{}}
}

// coldPack stores a pack of n small files with gap bytes between two of them, and returns the names of the files.
func coldPack(t *testing.T, n, gap int) (*copies, []gitpack.SHA) {
	var objs []gitpack.Object
	var files []gitpack.SHA
	for i := range n {
		file := gitpack.Object{Type: gitpack.Blob, Data: fmt.Appendf(nil, "file %d", i)}
		between := fmt.Appendf(noise(uint64(i), gap), "%d", i)
		objs = append(objs, file, gitpack.Object{Type: gitpack.Blob, Data: between})
		files = append(files, gitpack.Hash(gitpack.Blob, file.Data))
	}
	return copiesOf(t, objs), files
}

func skipBlob(gitpack.SHA, []byte) error { return nil }

// TestASingleOpenDoesNotWaitForTheReadAheadOfColdStreams: the read ahead of cold streams can use every permit that it may
// hold, and each stream reads its first blob besides. The open of one file must find one of the reserve, also for a range
// that a stream still queues for, because the read of the stream can wait much longer.
func TestASingleOpenDoesNotWaitForTheReadAheadOfColdStreams(t *testing.T) {
	t.Parallel()
	st, files := coldPack(t, 80, 134<<10)
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		st.wait = func(ctx context.Context, _ string) {
			if bucket.Ahead(ctx) || bucket.Bulk(ctx) {
				<-gate
			}
		}
		svc := store.New(bucket.Limit(st, bucket.NewSlots(bucket.DefaultReads, bucket.ReservedReads)), st, store.WithGrace(grace), store.WithRangeCache(0))
		defer svc.StopLoads()
		read := func(r store.Repo, shas []gitpack.SHA) time.Duration {
			ctx, stats := store.WithStats(bucket.WithBulk(t.Context(), len(shas) > 1))
			if err := svc.BlobsEach(ctx, r, shas, nil, skipBlob); err != nil {
				t.Error(err)
			}
			return time.Duration(stats.PermitNanos.Load())
		}
		var wg sync.WaitGroup
		var queued atomic.Int64
		for i := range 40 {
			wanted := files
			if i >= 10 {
				wanted = files[:40]
			}
			wg.Go(func() { queued.Add(int64(read(copyOf("stream", i), wanted))) })
			synctest.Wait()
		}
		if n := st.mostOf(copyOf("stream", 0)); n != 32 {
			t.Errorf("a window of a stream has %d reads at work, want 32", n)
		}
		time.Sleep(time.Second)
		for i, sha := range files {
			if waited := read(copyOf("stream", i%10), []gitpack.SHA{sha}); waited != 0 {
				t.Errorf("a single open waited %v for a permit, want one of the reserve", waited)
			}
		}
		close(gate)
		wg.Wait()
		if queued.Load() < int64(time.Second) {
			t.Error("no stream waited for a permit, so the service was not busy")
		}
	})
}

// TestTheLoadOfALayerReportsItsWaitForAPermit: the load of a layer is a shared read with counts of its own, and the
// request that it serves must see its wait, also when the load fails.
func TestTheLoadOfALayerReportsItsWaitForAPermit(t *testing.T) {
	t.Parallel()
	for _, lost := range []bool{false, true} {
		st, files := coldPack(t, 160, 1<<10)
		if lost {
			st.Store = mem.New()
		}
		synctest.Test(t, func(t *testing.T) {
			st.wait = func(context.Context, string) { time.Sleep(10 * time.Millisecond) }
			limited := bucket.Limit(st, bucket.NewSlots(1, 0))
			svc := store.New(limited, st, store.WithGrace(grace), store.WithRangeCache(0))
			defer svc.StopLoads()
			var wg sync.WaitGroup
			wg.Go(func() { _, _ = limited.GetRange(t.Context(), "repos/native/x/busy", 0, 1) })
			synctest.Wait()
			ctx, stats := store.WithStats(t.Context())
			if _, _, err := svc.Get(ctx, copyOf("one", 0), files[0]); (err != nil) != lost {
				t.Errorf("lost %v: err = %v", lost, err)
			}
			if waited := time.Duration(stats.PermitNanos.Load()); waited != 10*time.Millisecond {
				t.Errorf("lost %v: the request saw a wait of %v, want the 10ms of the load", lost, waited)
			}
			wg.Wait()
		})
	}
}

// TestALookupDoesNotWaitForTheIndexReadsOfAStream: a lookup of many names shares the reads of index blocks, and must not
// join one that a stream still queues for.
func TestALookupDoesNotWaitForTheIndexReadsOfAStream(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for range 8 {
		w.push(600)
	}
	st := &copies{Store: w.mem, PackIndex: w.meta, now: map[string]int{}, most: map[string]int{}}
	synctest.Test(t, func(t *testing.T) {
		gate, held := make(chan struct{}), atomic.Int64{}
		st.wait = func(ctx context.Context, read string) {
			if bucket.Ahead(ctx) {
				if strings.Contains(read, "midx/") {
					held.Add(1)
				}
				<-gate
			}
		}
		svc := store.New(st, st, store.WithGrace(grace))
		defer svc.StopLoads()
		var wg sync.WaitGroup
		wg.Go(func() {
			if err := svc.BlobsEach(t.Context(), copyOf("one", 0), w.have, nil, skipBlob); err != nil {
				t.Error(err)
			}
		})
		synctest.Wait()
		if held.Load() == 0 {
			t.Error("the stream reads no index block, so the lookup has nothing to join")
		}
		if _, err := svc.Has(t.Context(), copyOf("one", 0), w.have); err != nil {
			t.Error(err)
		}
		close(gate)
		wg.Wait()
	})
}
