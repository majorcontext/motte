package store_test

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

type heldBlocks struct {
	bucket.Store
	mu      sync.Mutex
	armed   bool
	waiting []chan struct{}
}

func (h *heldBlocks) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	h.mu.Lock()
	if h.armed && !strings.HasSuffix(key, ".pack") {
		c := make(chan struct{})
		h.waiting = append(h.waiting, c)
		h.mu.Unlock()
		<-c
	} else {
		h.mu.Unlock()
	}
	return h.Store.GetRange(ctx, key, off, n)
}

func (h *heldBlocks) releaseAll() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, c := range h.waiting {
		close(c)
	}
	n := len(h.waiting)
	h.waiting = nil
	return n
}

// A has of many names over a layer whose blocks miss the cache waits one bucket round trip per block when it reads them
// one after another.
func TestHasReadsTheBlocksOfALayerTogether(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for range 24 {
		w.push(64)
	}
	synctest.Test(t, func(t *testing.T) {
		h := &heldBlocks{Store: w.mem}
		svc := store.New(h, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithRunGapBlocks(-1))
		if _, err := svc.Has(t.Context(), repo, w.have[:1]); err != nil {
			t.Fatal(err)
		}
		h.armed = true
		done := make(chan []bool, 1)
		go func() {
			got, err := svc.Has(t.Context(), repo, w.have)
			if err != nil {
				t.Error(err)
			}
			done <- got
		}()
		rounds, widest := 0, 0
		for {
			synctest.Wait()
			if n := h.releaseAll(); n > 0 {
				rounds, widest = rounds+1, max(widest, n)
				continue
			}
			got := <-done
			for i, ok := range got {
				if !ok {
					t.Fatalf("name %d of %d is absent", i, len(got))
				}
			}
			break
		}
		if widest < 4 {
			t.Errorf("%d rounds of block reads, at most %d at once, want the 5 missing blocks of the large layer in one round", rounds, widest)
		}
	})
}

// A scan of more blocks than the layer cache holds evicted the layer handles, so every later lookup read its layers
// from the bucket again.
func TestABlockScanLeavesTheLayerHandlesCached(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.push(4)
	b := &spy{Store: w.mem}
	svc := store.New(b, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	if _, err := svc.Has(t.Context(), repo, w.have[:1]); err != nil {
		t.Fatal(err)
	}
	store.ScanBlocksForTest(svc, 160<<20)
	before := b.reads.Load()
	if _, err := svc.Has(t.Context(), repo, w.have[:1]); err != nil {
		t.Fatal(err)
	}
	if n := b.reads.Load() - before; n != 0 {
		t.Errorf("%d bucket reads after a block scan, want 0: the scan evicted a layer handle", n)
	}
}

// A handle larger than the bound of the handle cache took the cache past its bound, and a request counted an estimate
// of a load, not the bytes that it read.
func TestALayerHandleLargerThanTheHandleCacheStaysChargedOutsideIt(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.push(64)
	var idx int64
	for _, k := range w.mem.keys() {
		if strings.HasSuffix(k, ".idx") {
			w.mem.mu.Lock()
			idx += int64(len(w.mem.m[k]))
			w.mem.mu.Unlock()
		}
	}
	b := &spy{Store: w.mem}
	svc := store.New(b, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithHandleCacheBytes(idx-1))
	ctx, st := store.WithStats(t.Context())
	if _, err := svc.Has(ctx, repo, w.have[:1]); err != nil {
		t.Fatal(err)
	}
	if got := st.HandleBytes.Load(); got != idx {
		t.Errorf("handle_load_bytes %d, want the %d bytes of the index that the load read", got, idx)
	}
	if c := svc.CacheStats(); c.HandleResident > idx-1 || c.IndexResident < idx {
		t.Errorf("handle cache %d bytes over a bound of %d, layer cache %d: want the handle charged to the layer cache", c.HandleResident, idx-1, c.IndexResident)
	}
	before := b.reads.Load()
	if _, err := svc.Has(t.Context(), repo, w.have[:1]); err != nil {
		t.Fatal(err)
	}
	if n := b.reads.Load() - before; n != 0 {
		t.Errorf("%d bucket reads for a kept handle, want 0", n)
	}
}

// Large handles go to the layer cache, so a warm-up that watched only the handle cache kept loading large handles that
// evicted each other.
func TestWarmStopsWhenLargeHandlesEvictEachOther(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	store.SetTailLimits(w.svc, 100, 100)
	store.SetMergePacks(w.svc, 1)
	for range 6 {
		w.push(4)
	}
	layers := int64(w.layers())
	all := store.New(w.mem, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	if err := all.Warm(t.Context(), []store.Repo{repo}, 1); err != nil {
		t.Fatal(err)
	}
	total := all.CacheStats().HandleResident
	svc := store.New(w.mem, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithHandleCacheBytes(1), store.WithLayerCacheBytes(total*5/(2*layers)))
	if err := svc.Warm(t.Context(), []store.Repo{repo}, 1); err != nil {
		t.Fatal(err)
	}
	if loads := svc.CacheStats().HandleLoads; layers < 6 || loads > 4 {
		t.Errorf("the warm-up loaded %d of %d large handles into a layer cache that holds 2, want it to stop after the load that the first eviction found queued", loads, layers)
	}
}

func TestHasAnswersAbsentWhenALayerFileIsGone(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.push(2)
	for _, k := range w.mem.keys() {
		if !strings.HasSuffix(k, ".pack") {
			w.mem.mu.Lock()
			delete(w.mem.m, k)
			w.mem.mu.Unlock()
		}
	}
	got, err := w.cold().Has(t.Context(), repo, w.have)
	if err != nil || len(got) != 2 || got[0] || got[1] {
		t.Errorf("%v, %v, want two absent names and no error", got, err)
	}
}

func TestHasAnswersAbsentWhenABlockIsGoneAfterItsLayerLoaded(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for range 24 {
		w.push(64)
	}
	svc := w.cold()
	if _, err := svc.Has(t.Context(), repo, w.have[:1]); err != nil {
		t.Fatal(err)
	}
	for _, k := range w.mem.keys() {
		if !strings.HasSuffix(k, ".pack") {
			w.mem.mu.Lock()
			delete(w.mem.m, k)
			w.mem.mu.Unlock()
		}
	}
	got, err := svc.Has(t.Context(), repo, w.have)
	if err != nil || !got[0] || !slices.Contains(got, false) {
		t.Errorf("%v, first name present: %v, every name present: %v, want the name of the cached block present and the names of the gone blocks absent", err, got[0], !slices.Contains(got, false))
	}
}

type rangeLog struct {
	bucket.Store
	key   string
	mu    sync.Mutex
	sizes []int64
}

func (r *rangeLog) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if key == r.key {
		r.mu.Lock()
		r.sizes = append(r.sizes, n)
		r.mu.Unlock()
	}
	return r.Store.GetRange(ctx, key, off, n)
}

// A has of names spread over a cold directory layer waits for one bucket read for each block. It reads the missing
// blocks that it needs in runs instead: near blocks in one read, a run of at most warmChunk blocks.
func TestHasReadsNearMissingBlocksInOneRun(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for range 24 {
		w.push(192)
	}
	probe := w.cold()
	key, blocks, _, need, err := store.DirBlocks(probe, repo, w.have)
	if err != nil || blocks < 11 {
		t.Fatalf("directory layer of %d blocks, %v: the test needs at least 11", blocks, err)
	}
	byBlock := map[int][]gitpack.SHA{}
	for j, b := range need {
		byBlock[b] = append(byBlock[b], w.have[j])
	}
	from := func(bs ...int) []gitpack.SHA {
		var out []gitpack.SHA
		for _, b := range bs {
			if len(byBlock[b]) == 0 {
				t.Fatalf("no name needs block %d", b)
			}
			out = append(out, byBlock[b][0])
		}
		return out
	}
	for _, tc := range []struct {
		name  string
		names []gitpack.SHA
		chunk int
		reads int
	}{
		{"gap of 8 blocks", from(0, 9), 0, 1},
		{"gap of 9 blocks", from(0, 10), 0, 2},
		{"run at the cap", from(0, 1, 2), 3, 1},
		{"run over the cap", from(0, 1, 2, 3), 3, 2},
	} {
		log := &rangeLog{Store: w.mem, key: key}
		opts := []store.Option{store.WithClock(w.clock), store.WithGrace(grace)}
		if tc.chunk > 0 {
			opts = append(opts, store.WithWarmChunkBlocks(tc.chunk))
		}
		svc := store.New(log, w.meta, opts...)
		if _, _, _, _, err := store.DirBlocks(svc, repo, nil); err != nil {
			t.Fatal(err)
		}
		log.sizes = nil
		ctx, st := store.WithStats(t.Context())
		got, err := svc.Has(ctx, repo, tc.names)
		if err != nil || slices.Contains(got, false) {
			t.Fatalf("%s: %v, every name present: %v", tc.name, err, !slices.Contains(got, false))
		}
		if len(log.sizes) != tc.reads {
			t.Errorf("%s: %d reads of the layer %v, want %d", tc.name, len(log.sizes), log.sizes, tc.reads)
		}
		var sum int64
		for _, n := range log.sizes {
			sum += n
		}
		if st.IndexReads.Load() < int64(len(log.sizes)) || st.IndexBytes.Load() < sum {
			t.Errorf("%s: the request counted %d index reads of %d bytes, want at least %d of %d", tc.name, st.IndexReads.Load(), st.IndexBytes.Load(), len(log.sizes), sum)
		}
	}
}

type failFirstRun struct {
	bucket.Store
	key    string
	mu     sync.Mutex
	failed bool
}

func (f *failFirstRun) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if key != f.key || n <= store.MidxBlockBytes {
		return f.Store.GetRange(ctx, key, off, n)
	}
	f.mu.Lock()
	first := !f.failed
	f.failed = true
	f.mu.Unlock()
	if first {
		return nil, bucket.ErrNotFound
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

// A failed run must end the other runs of its lookup: a run that waits on the bucket after the failure would hold the
// lookup, and its fallback, until its own read times out.
func TestHasEndsTheOtherRunsWhenARunFails(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for range 24 {
		w.push(192)
	}
	probe := w.cold()
	key, _, _, need, err := store.DirBlocks(probe, repo, w.have)
	if err != nil {
		t.Fatal(err)
	}
	first := map[int]gitpack.SHA{}
	for j, b := range need {
		if _, ok := first[b]; !ok && b >= 0 {
			first[b] = w.have[j]
		}
	}
	var names []gitpack.SHA
	for _, b := range []int{0, 1, 3, 4, 6, 7} {
		sha, ok := first[b]
		if !ok {
			t.Fatalf("no name needs block %d", b)
		}
		names = append(names, sha)
	}
	synctest.Test(t, func(t *testing.T) {
		svc := store.New(&failFirstRun{Store: w.mem, key: key}, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithRunGapBlocks(0))
		if _, _, _, _, err := store.DirBlocks(svc, repo, nil); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		got, err := svc.Has(t.Context(), repo, names)
		if err != nil || slices.Contains(got, false) {
			t.Fatalf("%v, every name present: %v, want the answers of the lookup of each name alone", err, !slices.Contains(got, false))
		}
		if d := time.Since(start); d >= store.BlockTimeout {
			t.Errorf("the lookup took %v, want the other runs ended at the failure, before their read timeout of %v", d, store.BlockTimeout)
		}
	})
}
