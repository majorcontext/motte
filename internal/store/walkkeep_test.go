package store_test

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

func newService(w *world, b bucket.Store) *store.Service {
	return store.New(b, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
}

func extend(t *testing.T, w *world, parents []gitpack.SHA, n, pad int) gitpack.SHA {
	t.Helper()
	body := fmt.Sprintf("tree %s\n", gitpack.Hash(gitpack.Tree, nil))
	for _, p := range parents {
		body += fmt.Sprintf("parent %s\n", p)
	}
	body += fmt.Sprintf("author a <a@x> %d +0000\ncommitter a <a@x> %d +0000\n\nn%d %s\n", 1700000000+n, 1700000000+n, n, strings.Repeat("y", pad))
	o := gitpack.Object{Type: gitpack.Commit, Data: []byte(body)}
	if _, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{o}); err != nil {
		t.Fatal(err)
	}
	w.svc.WaitKept()
	return gitpack.Hash(o.Type, o.Data)
}

type walkReads struct {
	bucket.Store
	n, wide atomic.Int64
}

func (b *walkReads) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.Contains(key, "/walks/") && n >= 1<<10 {
		b.n.Add(1)
	} else if !strings.Contains(key, "/walks/") && n >= 64<<10 {
		b.wide.Add(1)
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func TestAKeptWalkOfTheNewTipIsDerivedAndServedWithoutReadingPacks(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	shas := commitChain(t, w, 1000, 400)
	first := newService(w, w.spy)
	first.KeepWalk(repo, "main", 1, shas[999])
	first.WaitKept()
	tip := extend(t, w, []gitpack.SHA{shas[999]}, 1000, 100)

	parentReads := &walkReads{Store: w.spy}
	mover := newService(w, parentReads)
	mover.KeepWalk(repo, "main", 2, tip)
	mover.WaitKept()
	if parentReads.n.Load() != 1 || parentReads.wide.Load() != 0 {
		t.Fatalf("the precompute read %d kept walks and %d windows of packs, want the walk of the parent and no window: it must derive and not walk", parentReads.n.Load(), parentReads.wide.Load())
	}

	reader := newService(w, w.spy)
	before := w.spy.reads.Load()
	got, err := reader.CommitWalk(t.Context(), repo, tip, 1000, 4<<20, nil)
	if err != nil || len(got) != 1000 || got[0].SHA != tip {
		t.Fatalf("walk of the new tip: %d commits, %v", len(got), err)
	}
	if reads := w.spy.reads.Load() - before; reads != 1 {
		t.Fatalf("a fresh walk of the new tip made %d bucket reads, want the one read of the kept object and none of a pack", reads)
	}
}

func buildHistory(t *testing.T, w *world, rng *rand.Rand, n int) []gitpack.SHA {
	t.Helper()
	var shas []gitpack.SHA
	for i := range n {
		var parents []gitpack.SHA
		switch r := rng.IntN(20); {
		case i == 0 || r == 0:
		case r < 5 && i > 1:
			a, b := shas[i-1], shas[rng.IntN(i-1)]
			parents = []gitpack.SHA{a, b}
		default:
			parents = []gitpack.SHA{shas[i-1]}
		}
		shas = append(shas, extend(t, w, parents, i, rng.IntN(500)))
	}
	return shas
}

func TestADerivedWalkEqualsTheFullWalkOnRandomHistories(t *testing.T) {
	t.Parallel()
	limits := []int{1, 2, 5, 17, 1000}
	bounds := []int64{1, 300, 1500, 4000, 1 << 20}
	for seed := range uint64(3) {
		w := newWorld(t)
		rng := rand.New(rand.NewPCG(seed, 7))
		shas := buildHistory(t, w, rng, 40)
		parent := shas[rng.IntN(len(shas))]
		tip := extend(t, w, []gitpack.SHA{parent}, 100, rng.IntN(500))
		for range 6 {
			limit, bound := limits[rng.IntN(len(limits))], bounds[rng.IntN(len(bounds))]
			if _, err := w.svc.CommitWalk(t.Context(), repo, parent, limit, bound, nil); err != nil {
				t.Fatal(err)
			}
			w.svc.WaitKept()
			svc := newService(w, w.spy)
			derived, ok, err := store.WalkBytes(svc, repo, tip, limit, bound, true)
			if err != nil || !ok {
				t.Fatalf("seed %d limit %d bound %d: derive = %v, %v", seed, limit, bound, ok, err)
			}
			full, ok, err := store.WalkBytes(svc, repo, tip, limit, bound, false)
			if err != nil || !ok {
				t.Fatalf("seed %d: full walk = %v, %v", seed, ok, err)
			}
			if !bytes.Equal(derived, full) {
				t.Fatalf("seed %d limit %d bound %d: the derived walk differs from the full walk", seed, limit, bound)
			}
		}
	}
}

type gatedPackBucket struct {
	bucket.Store
	reached chan struct{}
	release chan struct{}
}

func (g *gatedPackBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	select {
	case g.reached <- struct{}{}:
		<-g.release
	default:
	}
	return g.Store.GetRange(ctx, key, off, n)
}

func TestRapidMovesOfOneRefKeepTheFirstAndTheNewestTip(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	shas := commitChain(t, w, 12, 50)
	g := &gatedPackBucket{Store: w.spy, reached: make(chan struct{}, 1), release: make(chan struct{})}
	svc := newService(w, g)
	svc.KeepWalk(repo, "main", 1, shas[1])
	<-g.reached
	for i, sha := range shas[2:] {
		svc.KeepWalk(repo, "main", int64(i+2), sha)
	}
	svc.KeepWalk(repo, "main", 3, shas[3])
	close(g.release)
	svc.WaitKept()
	names := walkNames(t, w)
	if len(names) != 2 {
		t.Fatalf("%d walks kept after 11 moves, want the first tip and the newest: %v", len(names), names)
	}
	for _, sha := range []gitpack.SHA{shas[1], shas[11]} {
		if !strings.Contains(strings.Join(names, " "), sha.String()) {
			t.Errorf("no walk kept for %s: %v", sha, names)
		}
	}
}

func TestPrecomputedWalksStayAtTheRetentionBoundWithoutMaintenance(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	shas := commitChain(t, w, 3*store.WalkRetention, 20)
	svc := newService(w, w.spy)
	for i, sha := range shas {
		svc.KeepWalk(repo, "main", int64(i+1), sha)
		svc.WaitKept()
		if got := len(walkNames(t, w)); got > store.WalkRetention {
			t.Fatalf("after %d moves %d walks are kept, want at most %d", i+1, got, store.WalkRetention)
		}
	}
	if got := len(walkNames(t, w)); got < 32 {
		t.Fatalf("%d walks kept, want the newest 32 at least", got)
	}
}

func TestALateEnqueueOfAnOlderGenerationIsRefusedWhileANewerOneRuns(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	shas := commitChain(t, w, 8, 50)
	g := &gatedPackBucket{Store: w.spy, reached: make(chan struct{}, 1), release: make(chan struct{})}
	svc := newService(w, g)
	svc.KeepWalk(repo, "main", 5, shas[5])
	<-g.reached
	svc.KeepWalk(repo, "main", 4, shas[4])
	close(g.release)
	svc.WaitKept()
	svc.KeepWalk(repo, "main", 3, shas[3])
	svc.WaitKept()
	names := strings.Join(walkNames(t, w), " ")
	if !strings.Contains(names, shas[5].String()) || strings.Contains(names, shas[4].String()) || strings.Contains(names, shas[3].String()) {
		t.Fatalf("kept %s, want only the walk of generation 5", names)
	}
}

func TestAnOlderGenerationNeverReplacesAQueuedNewerOneAfterTheHighWaterMapIsCleared(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	shas := commitChain(t, w, 8, 50)
	g := &gatedPackBucket{Store: w.spy, reached: make(chan struct{}, 2), release: make(chan struct{})}
	svc := newService(w, g)
	svc.KeepWalk(repo, "main", 1, shas[1])
	svc.KeepWalk(repo, "other", 1, shas[1])
	<-g.reached
	svc.KeepWalk(repo, "dev", 7, shas[7])
	for i := range 4200 {
		svc.KeepWalk(repo, fmt.Sprintf("filler%d", i), 1, shas[1])
	}
	svc.KeepWalk(repo, "dev", 6, shas[6])
	if tip, ok := store.PendingTip(svc, repo, "dev"); !ok || tip != shas[7] {
		t.Fatalf("queued tip of dev = %v, %v, want the newer generation 7", tip, ok)
	}
	svc.StopKept()
	close(g.release)
	svc.WaitKept()
}
