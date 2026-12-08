package store_test

import (
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/store"
)

func landChain(t *testing.T, w *world, n int) gitpack.SHA {
	t.Helper()
	var parent []gitpack.SHA
	var tip gitpack.SHA
	for i := range n {
		tip = extend(t, w, parent, i, 300)
		parent = []gitpack.SHA{tip}
	}
	return tip
}

func TestAJobAfterEachBatchOfLandsLeavesAWalkWithFewBucketReadsWithoutMaintenance(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	svc := newService(w, w.spy)
	store.SetTailLimits(svc, 4, 8)
	var parent []gitpack.SHA
	var tip gitpack.SHA
	for i := range 64 {
		tip = extend(t, w, parent, i, 300)
		parent = []gitpack.SHA{tip}
		if i%4 == 3 {
			svc.KeepWalk(repo, "main", int64(i), tip)
			svc.WaitKept()
		}
	}
	fresh := newService(w, w.spy)
	before := w.spy.reads.Load()
	if got, err := fresh.CommitWalk(t.Context(), repo, tip, 63, 4<<20, nil); err != nil || len(got) != 63 {
		t.Fatalf("walk: %d commits, %v", len(got), err)
	}
	if reads := w.spy.reads.Load() - before; reads > 16 {
		t.Fatalf("a walk of 63 commits after 64 lands and a job for each 4 made %d bucket reads, want at most 16, not about 64: a read for each pack is the cost", reads)
	}
}

func TestTheTailCompactionDoesNothingWithFewPacksOrAfterMaintenance(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	landChain(t, w, 10)
	if w.svc.CompactTailForTest(repo) {
		t.Fatal("10 small packs were compacted, want the run to wait for 16")
	}
	landChain(t, w, 60)
	for range 4 {
		if err := w.svc.Maintain(t.Context(), repo); err != nil {
			t.Fatal(err)
		}
	}
	if w.svc.CompactTailForTest(repo) {
		t.Fatal("the tail was compacted again after maintenance had compacted it")
	}
}
