package store_test

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

func TestBlobsEachWithDeliversInOrderInsideItsPool(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.push(40)
	var want [][]byte
	for _, objs := range w.sent {
		for _, o := range objs {
			want = append(want, o.Data)
		}
	}
	trees, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Tree}})
	if err != nil {
		t.Fatal(err)
	}
	missing := gitpack.Hash(gitpack.Blob, []byte("absent"))
	big, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Blob, Data: bytes.Repeat([]byte("b"), 4096)}})
	if err != nil {
		t.Fatal(err)
	}
	refused := errors.New("refused")
	with := func(at int, sha gitpack.SHA) []gitpack.SHA {
		return append(append(append([]gitpack.SHA{}, w.have[:at]...), sha), w.have[at:]...)
	}
	for _, c := range []struct {
		name string
		shas []gitpack.SHA
		upto int
		err  error
	}{
		{"blobs", w.have, len(w.have), nil},
		{"a tree read ahead", with(25, trees[0]), 25, store.ErrInvalid},
		{"a missing blob", with(10, missing), 10, store.ErrNotFound},
		{"a blob that grow refuses", with(12, big[0]), 12, refused},
	} {
		var costs, got, grows atomic.Int64
		held := int64(0)
		pool := store.BlobPool{Workers: 4, Bytes: 3, Cost: func(int64) int64 { costs.Add(1); return 1 }}
		grow := func(n int64) error {
			grows.Add(1)
			if n >= 4096 {
				return refused
			}
			return nil
		}
		err := w.cold().BlobsEachWith(t.Context(), repo, c.shas, grow, pool, func(sha gitpack.SHA, data []byte) error {
			i := got.Add(1) - 1
			held = max(held, costs.Load()-i)
			if !bytes.Equal(data, want[i]) {
				t.Errorf("%s: blob %d is %q, want %q", c.name, i, data, want[i])
			}
			return nil
		})
		if c.err == refused && grows.Load() != int64(c.upto)+1 {
			t.Errorf("%s: grow called %d times, want once for each blob up to the one that it refuses", c.name, grows.Load())
		}
		if !errors.Is(err, c.err) || got.Load() != int64(c.upto) || held > pool.Bytes+1 {
			t.Errorf("%s: %v after %d blobs, %d costed and not delivered, want %v after %d, at most the pool and the blob that waits for it, %d", c.name, err, got.Load(), held, c.err, c.upto, pool.Bytes+1)
		}
	}
}

func TestBlobsEachWithLeavesNoWorkerAfterFnStops(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.push(40)
	stop := errors.New("stop")
	synctest.Test(t, func(t *testing.T) {
		n := 0
		pool := store.BlobPool{Workers: 4, Bytes: 8, Cost: func(int64) int64 { return 1 }}
		err := w.svc.BlobsEachWith(t.Context(), repo, w.have, nil, pool, func(gitpack.SHA, []byte) error {
			if n++; n == 5 {
				return stop
			}
			return nil
		})
		if !errors.Is(err, stop) || n != 5 {
			t.Errorf("%v after %d blobs, want the error of fn after 5", err, n)
		}
	})
}

func TestBlobsEachWithReadsADeltaOfALargeBaseInItsTurn(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.push(8)
	base := bytes.Repeat([]byte("base "), 16<<10)
	small := []byte("a small blob stored as a delta of a large base")
	body := []byte("PACK\x00\x00\x00\x02\x00\x00\x00\x02")
	at := len(body)
	body = append(body, entryBytes(3, nil, base)...)
	off := len(body)
	body = append(body, entryBytes(6, gitpack.EncodeOfs(int64(off-at)), insertDelta(len(base), small))...)
	sum := sha1.Sum(body)
	pack := append(body, sum[:]...)
	sb, ss := gitpack.Hash(gitpack.Blob, base), gitpack.Hash(gitpack.Blob, small)
	es := []gitpack.IdxEntry{{Name: sb, Off: uint32(at)}, {Name: ss, Off: uint32(off)}}
	slices.SortFunc(es, func(a, b gitpack.IdxEntry) int { return bytes.Compare(a.Name[:], b.Name[:]) })
	id := sha256.Sum256(pack)
	if err := w.svc.ImportPack(t.Context(), repo, hex.EncodeToString(id[:]), gitpack.BuildIdx(es, sum), pack); err != nil {
		t.Fatal(err)
	}
	for _, pos := range []int{4, 0} {
		shas := slices.Insert(slices.Clone(w.have), pos, ss)
		var got [][]byte
		pool := store.BlobPool{Workers: 4, Bytes: 1 << 20, Cost: func(n int64) int64 { return 3 * n }}
		err := w.cold().BlobsEachWith(t.Context(), repo, shas, nil, pool, func(_ gitpack.SHA, data []byte) error {
			got = append(got, data)
			return nil
		})
		if err != nil || len(got) != len(shas) || !bytes.Equal(got[pos], small) {
			t.Errorf("%v, %d blobs, the delta at %d read as %q, want %d blobs and %q", err, len(got), pos, got[min(pos, len(got)-1)], len(shas), small)
		}
	}
}

func TestAStopOfFnCancelsThePrefetchOfTheNextBatch(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.push(256)
	before := w.mem.keys()
	w.push(4)
	second := ""
	for _, k := range w.mem.keys() {
		if !slices.Contains(before, k) && strings.HasSuffix(k, ".pack") {
			second = k
		}
	}
	svc := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	stop := errors.New("stop")
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		w.spy.hold = func(key string) chan struct{} {
			if key == second {
				return release
			}
			return nil
		}
		pool := store.BlobPool{Workers: 4, Bytes: 8, Cost: func(int64) int64 { return 1 }}
		start := time.Now()
		err := svc.BlobsEachWith(t.Context(), repo, w.have, nil, pool, func(gitpack.SHA, []byte) error { return stop })
		waited := time.Since(start)
		close(release)
		if second == "" || !errors.Is(err, stop) || waited != 0 {
			t.Errorf("pack %q, %v after %v, want the error of fn at once, without the read of the next batch", second, err, waited)
		}
	})
}

func (b *memBucket) keys() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []string
	for k := range b.m {
		out = append(out, k)
	}
	return out
}

// A blob stream reads index blocks that no later request reads again. Kept in the layer cache, the blocks of a
// stream of thousands of blobs evicted the blocks that point lookups reuse.
func TestABlobStreamKeepsItsBlocksOutOfTheLayerCache(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	store.SetTailLimits(w.svc, 3, 3)
	for range 3 {
		w.push(192)
	}
	svc := w.cold()
	store.SetStreamBlockBytes(svc, 16<<20)
	if _, blocks, _, _, err := store.DirBlocks(svc, repo, w.have); err != nil || blocks < 2 {
		t.Fatalf("directory layer of %d blocks, %v: the test needs blocks", blocks, err)
	}
	store.DropLayers(svc)
	if err := svc.BlobsEach(t.Context(), repo, w.have, func(int64) error { return nil }, func(gitpack.SHA, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if c := svc.CacheStats(); c.IndexResident != 0 || c.StreamBlockResident == 0 {
		t.Errorf("a blob stream left %d bytes in the layer cache and %d in the stream block cache, want 0 and more", c.IndexResident, c.StreamBlockResident)
	}
}

// A stream's range reads had no cause, so a span could not tell prefetch runs from reads that bypassed them.
func TestABlobStreamNamesTheCauseOfEachRangeRead(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for range 4 {
		w.push(192)
	}
	ctx, st := store.WithStats(t.Context())
	if err := w.cold().BlobsEach(ctx, repo, w.have, func(int64) error { return nil }, func(gitpack.SHA, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	a := map[string]int64{}
	for _, kv := range st.Attrs() {
		a[string(kv.Key)] = kv.Value.AsInt64()
	}
	if a["prefetch_reads"] == 0 || a["packs_touched"] == 0 || a["prefetch_reads"]+a["demand_reads"]+a["miss_reads"]+a["base_reads"] != a["range_reads"] {
		t.Errorf("range reads %d by cause %v, want them all named and some by prefetch", a["range_reads"], a)
	}
}

func TestABlobStreamSharesTheLayerCacheByDefault(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	store.SetTailLimits(w.svc, 3, 3)
	for range 3 {
		w.push(192)
	}
	svc := w.cold()
	store.DropLayers(svc)
	if err := svc.BlobsEach(t.Context(), repo, w.have, func(int64) error { return nil }, func(gitpack.SHA, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if c := svc.CacheStats(); c.IndexResident == 0 || c.StreamBlockResident != 0 {
		t.Errorf("a blob stream left %d bytes in the layer cache and %d in the stream block cache, want more and 0", c.IndexResident, c.StreamBlockResident)
	}
}

// TestAStreamDeliversItsFirstBlobBeforeItsFirstWindowIsRead: the first frame of a stream waited for the read-ahead of the
// whole window, so one slow read of the window held back a blob that was ready.
func TestAStreamDeliversItsFirstBlobBeforeItsFirstWindowIsRead(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.push(1)
	before := w.mem.keys()
	w.push(4)
	second := ""
	for _, k := range w.mem.keys() {
		if !slices.Contains(before, k) && strings.HasSuffix(k, ".pack") {
			second = k
		}
	}
	svc := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		w.spy.hold = func(key string) chan struct{} {
			if key == second {
				return release
			}
			return nil
		}
		first, done := make(chan struct{}), make(chan error, 1)
		var once sync.Once
		go func() {
			done <- svc.BlobsEach(t.Context(), repo, w.have, nil, func(gitpack.SHA, []byte) error {
				once.Do(func() { close(first) })
				return nil
			})
		}()
		synctest.Wait()
		select {
		case <-first:
		default:
			t.Error("the first blob waited for the reads of the rest of its window")
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
