package store_test

import (
	"context"
	"errors"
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
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

// Writers of one repository in one process queue for its manifest and lose no swap to each other, and each of their
// objects is readable when its write returns.
func TestConcurrentWritesOfOneRepositoryLoseNoManifestSwap(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	const writers = 48
	names := make([]gitpack.SHA, writers)
	var wg sync.WaitGroup
	for i := range writers {
		wg.Go(func() {
			got, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Blob, Data: fmt.Appendf(nil, "writer %d", i)}})
			if err != nil {
				t.Error(err)
				return
			}
			names[i] = got[0]
		})
	}
	wg.Wait()
	for i, n := range names {
		if _, data, err := w.svc.Get(t.Context(), repo, n); err != nil || string(data) != fmt.Sprintf("writer %d", i) {
			t.Fatalf("object of writer %d: %q, %v", i, data, err)
		}
	}
	st := w.svc.MaintStats()
	if st.ManifestConflicts[0] != 0 || st.ManifestSwaps[0] == 0 || st.ManifestSwaps[0] > writers {
		t.Errorf("%d writers made %d add swaps and lost %d; want at most one swap each and no loss", writers, st.ManifestSwaps[0], st.ManifestConflicts[0])
	}
}

// staleIndex has no manifest and loses every swap, as a repository whose manifest changes faster than a writer reads it.
type staleIndex struct{ store.PackIndex }

func (staleIndex) Manifest(context.Context, string) (meta.Manifest, error) {
	return meta.Manifest{}, meta.ErrNotFound
}

func (staleIndex) SwapManifest(context.Context, string, int64, []byte) (int64, error) {
	return 0, meta.ErrManifestStale
}

func (staleIndex) RetireFiles(context.Context, string, []string, time.Time) error { return nil }

// A write that loses its swap 64 times fails with ErrBusy, which the service answers with 503, and it waits between
// the tries, so the 64 tries last more than a second.
func TestAWriteThatLosesEverySwapFailsWithErrBusyAfterBackingOff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		svc := store.New(mem.New(), staleIndex{})
		start := time.Now()
		_, err := svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Blob, Data: []byte("x")}})
		if !errors.Is(err, store.ErrBusy) || time.Since(start) < time.Second || svc.MaintStats().ManifestConflicts[0] != 64 {
			t.Errorf("err = %v after %v with %d lost swaps; want ErrBusy after at least 1 s and 64 lost swaps", err, time.Since(start), svc.MaintStats().ManifestConflicts[0])
		}
	})
}

// gateIndex holds the first read of a manifest until release closes, so that writers pile up behind the leader.
type gateIndex struct {
	store.PackIndex
	release chan struct{}
}

func (g gateIndex) Manifest(context.Context, string) (meta.Manifest, error) {
	<-g.release
	return meta.Manifest{}, meta.ErrNotFound
}

func (gateIndex) SwapManifest(context.Context, string, int64, []byte) (int64, error) { return 1, nil }

func (gateIndex) RetireFiles(context.Context, string, []string, time.Time) error { return nil }

// A writer that gives up while it waits must not strand the writers behind it, also when it is the next leader at the
// moment that the leader ends its batch. The writers queue behind a leader that a gate holds, then the first of them
// gives up while the gate opens.
func TestAWriterThatGivesUpAsTheLeaderEndsNeverStrandsTheQueue(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		for round := range 40 {
			g := gateIndex{release: make(chan struct{})}
			svc := store.New(mem.New(), g)
			cancels := make([]context.CancelFunc, 4)
			errs := make([]error, 4)
			var wg sync.WaitGroup
			for i := range 4 {
				ctx, cancel := context.WithCancel(t.Context())
				cancels[i] = cancel
				wg.Go(func() {
					_, errs[i] = svc.PutObjects(ctx, repo, []gitpack.Object{{Type: gitpack.Blob, Data: fmt.Appendf(nil, "round %d writer %d", round, i)}})
				})
				synctest.Wait()
			}
			if round%2 == 0 {
				cancels[1]()
				close(g.release)
			} else {
				close(g.release)
				cancels[1]()
			}
			wg.Wait()
			for i, err := range errs {
				if i != 1 && err != nil {
					t.Errorf("round %d writer %d: %v", round, i, err)
				}
				cancels[i]()
			}
		}
	})
}

// latencyBucket adds latency to the writes and reads of the bucket, as an object store across a network does.
type latencyBucket struct{ bucket.Store }

func (b latencyBucket) Create(ctx context.Context, key string, data []byte) (bool, error) {
	time.Sleep(5 * time.Millisecond) //lint:allow wallclock only the test of a burst calls this, inside its synctest bubble
	return b.Store.Create(ctx, key, data)
}

func (b latencyBucket) Get(ctx context.Context, key string) ([]byte, error) {
	time.Sleep(5 * time.Millisecond) //lint:allow wallclock only the test of a burst calls this, inside its synctest bubble
	return b.Store.Get(ctx, key)
}

// memIndex is a PackIndex in memory: the manifest row and nothing else that the writes need.
type memIndex struct {
	store.PackIndex
	mu   sync.Mutex
	body []byte
	gen  int64
}

func (m *memIndex) Manifest(context.Context, string) (meta.Manifest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.gen == 0 {
		return meta.Manifest{}, meta.ErrNotFound
	}
	return meta.Manifest{Generation: m.gen, Body: m.body}, nil
}

func (m *memIndex) SwapManifest(_ context.Context, _ string, expect int64, body []byte) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.gen != expect {
		return 0, meta.ErrManifestStale
	}
	m.gen, m.body = m.gen+1, body
	return m.gen, nil
}

func (m *memIndex) RetireFiles(context.Context, string, []string, time.Time) error { return nil }

// Writers that add layers faster than one tail merge runs must not leave the layers behind: a write that finds a merge
// running tells it to look again, and the merge repeats until no run is left, so the layers of a burst stay logarithmic
// in its objects once the merges that the writes started end, with no maintenance pass. A short tail run merges after
// its write returns, so the test waits for those merges before it counts.
func TestLayersStayLogarithmicAfterABurstOfConcurrentWrites(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		idx := &memIndex{}
		svc := store.New(latencyBucket{mem.New()}, idx)
		const writers, rounds = 32, 4
		var wg sync.WaitGroup
		for i := range writers {
			wg.Go(func() {
				for r := range rounds {
					if _, err := svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Blob, Data: fmt.Appendf(nil, "burst %d %d", i, r)}}); err != nil {
						t.Error(err)
					}
				}
			})
		}
		wg.Wait()
		svc.WaitKept()
		row, err := idx.Manifest(t.Context(), repo.String())
		if err != nil {
			t.Fatal(err)
		}
		m, err := midx.DecodeManifest(row.Body)
		if err != nil {
			t.Fatal(err)
		}
		if len(m.Layers) > 10 {
			t.Errorf("%d layers after %d concurrent writes of one object; want at most 10 (log2 of %d is 7)", len(m.Layers), writers*rounds, writers*rounds)
		}
	})
}

// gateBucket holds every write of a layer file until open is closed, as a tail merge on a slow bucket.
type gateBucket struct {
	bucket.Store
	open chan struct{}
}

func (b gateBucket) Create(ctx context.Context, key string, data []byte) (bool, error) {
	if strings.HasSuffix(key, ".midx") {
		<-b.open
	}
	return b.Store.Create(ctx, key, data)
}

// A write whose tail run is short returns before its tail merge ends, and a write whose tail run passes the bound
// waits for the merge, so the tail stays bounded while the merges are slow.
func TestAWriteWaitsForTheTailMergeOnlyWhenItsTailPassesTheBound(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		idx := &memIndex{}
		gate := gateBucket{mem.New(), make(chan struct{})}
		svc := store.New(gate, idx)
		var returned atomic.Int64
		go func() {
			for i := range 5 {
				if _, err := svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Blob, Data: fmt.Appendf(nil, "tail %d", i)}}); err != nil {
					t.Error(err)
				}
				returned.Add(1)
			}
		}()
		synctest.Wait()
		if n := returned.Load(); n != 4 {
			t.Errorf("%d writes returned while the tail merge was held, want 4: tails of 2 to 4 layers do not wait, a tail of 5 does", n)
		}
		close(gate.open)
		synctest.Wait()
		svc.WaitKept()
		if n := returned.Load(); n != 5 {
			t.Fatalf("%d writes returned after the merge ended, want 5", n)
		}
		m, err := midx.DecodeManifest(idx.body)
		if err != nil {
			t.Fatal(err)
		}
		st := svc.MaintStats()
		if len(m.Layers) != 1 || st.TailMergesAsync != 3 || st.TailMergesInline != 1 {
			t.Errorf("%d layers, %d async and %d inline tail merges; want 1 layer, 3 async, 1 inline", len(m.Layers), st.TailMergesAsync, st.TailMergesInline)
		}
	})
}

// After StopKept, a write of a short tail starts no background merge, so WaitKept does not wait for one that
// started after the stop.
func TestAWriteAfterStopKeptStartsNoBackgroundMerge(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		gate := gateBucket{mem.New(), make(chan struct{})}
		svc := store.New(gate, &memIndex{})
		svc.StopKept()
		for i := range 2 {
			if _, err := svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Blob, Data: fmt.Appendf(nil, "late %d", i)}}); err != nil {
				t.Fatal(err)
			}
		}
		done := make(chan struct{})
		go func() {
			svc.WaitKept()
			close(done)
		}()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Error("WaitKept waits for a background merge that started after StopKept")
		}
		close(gate.open)
	})
}
