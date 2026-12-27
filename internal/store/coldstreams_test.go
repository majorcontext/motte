package store_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"math/rand/v2"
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
// wait with the name of the read in each range read and keeps the most range reads that each repository had at work.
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
	c.mu.Lock()
	c.now[string(name)]++
	c.most[string(name)] = max(c.most[string(name)], c.now[string(name)])
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.now[string(name)]--
	}()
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

// coldPack stores a pack of 160 small files with gap bytes between two of them, and returns the names of the files.
func coldPack(t *testing.T, gap int) (*copies, []gitpack.SHA) {
	var objs []gitpack.Object
	var files []gitpack.SHA
	for i := range 160 {
		file := gitpack.Object{Type: gitpack.Blob, Data: fmt.Appendf(nil, "file %d", i)}
		between := fmt.Appendf(noise(uint64(i), gap), "%d", i)
		objs = append(objs, file, gitpack.Object{Type: gitpack.Blob, Data: between})
		files = append(files, gitpack.Hash(gitpack.Blob, file.Data))
	}
	return copiesOf(t, objs), files
}

func skipBlob(gitpack.SHA, []byte) error { return nil }

// TestASingleOpenFindsAPermitWhileColdStreamsRead: eight cold streams can use every read permit of the service, and the
// open of one file must not queue behind their read ahead. The duplicates of the hedge take permits too, and must stay
// within the share of the stream.
func TestASingleOpenFindsAPermitWhileColdStreamsRead(t *testing.T) {
	t.Parallel()
	st, files := coldPack(t, 134<<10)
	synctest.Test(t, func(t *testing.T) {
		st.wait = func(context.Context, string) { time.Sleep(15*time.Millisecond + rand.N(30*time.Millisecond)) }
		slots := bucket.NewSlots(bucket.DefaultReads, bucket.ReservedReads)
		limited := bucket.Limit(st, slots)
		svc := store.New(bucket.Hedge(limited, limited, bucket.HedgeConfig{Ratio: 1, Min: time.Millisecond, Max: time.Millisecond}), st, store.WithGrace(grace), store.WithRangeCache(0))
		defer svc.StopLoads()
		read := func(r store.Repo, shas []gitpack.SHA) (waited int64) {
			ctx, stats := store.WithStats(t.Context())
			if err := svc.BlobsEach(ctx, r, shas, nil, skipBlob); err != nil {
				t.Error(err)
			}
			return stats.PermitNanos.Load()
		}
		var wg sync.WaitGroup
		var queued atomic.Int64
		for i := range 8 {
			wg.Go(func() { queued.Add(read(copyOf("stream", i), files)) })
		}
		for i := range 10 {
			time.Sleep(5 * time.Millisecond)
			if waited := read(copyOf("open", i), files[7:8]); waited != 0 {
				t.Errorf("a single open waited %v for a permit, want one of the reserve", time.Duration(waited))
			}
		}
		wg.Wait()
		if queued.Load() == 0 {
			t.Error("no stream waited for a permit, so the service was not busy")
		}
		for i := range 8 {
			if most := st.mostOf(copyOf("stream", i)); most <= 32 || most > bucket.DefaultReads/4 {
				t.Errorf("a stream held %d permits, want more than 32 and at most a quarter of %d", most, bucket.DefaultReads)
			}
		}
		// The losers of the hedge end after the read that they duplicate.
		time.Sleep(time.Second)
	})
}

// TestAReadDoesNotWaitForAStreamThatStands: a small read must not join a range that a stream still queues for, nor wait
// for the read budget that the queued ranges of streams hold, nor behind a large read that waits for it.
func TestAReadDoesNotWaitForAStreamThatStands(t *testing.T) {
	t.Parallel()
	st, files := coldPack(t, 100<<10)
	for name, c := range map[string]struct {
		reads, reserved int64
	}{
		"one permit for the read ahead": {16, 15},
		"all permits":                   {bucket.DefaultReads, bucket.ReservedReads},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gate := make(chan struct{})
				st.wait = func(ctx context.Context, _ string) {
					if bucket.Yields(ctx) {
						<-gate
					}
				}
				svc := store.New(bucket.Limit(st, bucket.NewSlots(c.reads, c.reserved)), st, store.WithGrace(grace), store.WithRangeCache(0), store.WithReadBudget(10<<20))
				defer svc.StopLoads()
				var wg sync.WaitGroup
				for i := range 12 {
					wg.Go(func() {
						if err := svc.BlobsEach(t.Context(), copyOf("stream", i), files, nil, skipBlob); err != nil {
							t.Error(err)
						}
					})
				}
				synctest.Wait()
				rd, err := svc.Reader(t.Context(), copyOf("large", 0))
				if err != nil {
					t.Fatal(err)
				}
				wg.Go(func() { rd.Prefetch(t.Context(), files) })
				synctest.Wait()
				for _, sha := range files[:40] {
					if err := svc.BlobsEach(t.Context(), copyOf("stream", 0), []gitpack.SHA{sha}, nil, skipBlob); err != nil {
						t.Error(err)
					}
				}
				close(gate)
				wg.Wait()
			})
		})
	}
}

// TestTheLoadOfALayerReportsItsWaitForAPermit: the load of a layer is a shared read with counts of its own, and the
// request that it serves must see its wait, also when the load fails.
func TestTheLoadOfALayerReportsItsWaitForAPermit(t *testing.T) {
	t.Parallel()
	for _, lost := range []bool{false, true} {
		st, files := coldPack(t, 1<<10)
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

// TestTheOpenOfALargeFileHoldsFewPermits: a cancelled duplicate holds its permit until the store has stopped it, so the
// many reads of one large file could take a permit each.
func TestTheOpenOfALargeFileHoldsFewPermits(t *testing.T) {
	t.Parallel()
	large := gitpack.Object{Type: gitpack.Blob, Data: noise(1, 2<<20)}
	st := copiesOf(t, []gitpack.Object{large})
	synctest.Test(t, func(t *testing.T) {
		var seen sync.Map
		st.wait = func(_ context.Context, read string) {
			if _, dup := seen.LoadOrStore(read, true); dup {
				time.Sleep(200 * time.Millisecond)
			}
			time.Sleep(2 * time.Millisecond)
		}
		limited := bucket.Limit(st, bucket.NewSlots(bucket.DefaultReads, bucket.ReservedReads))
		svc := store.New(bucket.Hedge(limited, limited, bucket.HedgeConfig{Ratio: 1, Min: time.Millisecond, Max: time.Millisecond}), st, store.WithGrace(grace), store.WithRangeCache(0))
		defer svc.StopLoads()
		one := copyOf("large", 0)
		if err := svc.BlobsEach(t.Context(), one, []gitpack.SHA{gitpack.Hash(gitpack.Blob, large.Data)}, nil, skipBlob); err != nil {
			t.Error(err)
		}
		if most := st.mostOf(one); most < 2 || most > 6 {
			t.Errorf("the open of one file held %d permits, want the 4 of the file and at most 2 of an index", most)
		}
		time.Sleep(time.Second)
	})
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
			if bucket.Yields(ctx) {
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
