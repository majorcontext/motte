package store

import (
	"testing"

	"github.com/majorcontext/motte/internal/midx"
)

// The lead is a token that handoff sends to the oldest waiting write. A write that has the token and leaves must pass it
// on, and the last write that leaves ends the lead, or the writes behind it would wait for ever.
func TestAWriteThatLeavesWithTheLeadPassesItOn(t *testing.T) {
	t.Parallel()
	newReq := func() *manifestReq { return &manifestReq{wake: make(chan struct{}, 1)} }
	a, b := newReq(), newReq()
	q := &manifestQueue{busy: true, pending: []*manifestReq{a, b}}
	q.handoff()
	if !q.leave(a) || len(b.wake) != 1 || !q.busy {
		t.Fatalf("after a left with the lead: b has %d tokens, busy %v; want 1 token and busy", len(b.wake), q.busy)
	}
	if !q.leave(b) || q.busy || len(q.pending) != 0 {
		t.Fatalf("after b left: busy %v, %d waiting; want none and the lead ended", q.busy, len(q.pending))
	}
	if q.leave(a) {
		t.Error("a write that is not queued left again")
	}
}

// One layer takes at most inlineMaxObjects records and CompactMaxBytes of packs, as a merge does, or small packs would
// stay in a layer that no compaction takes. The other adds of the batch make their own layers.
func TestGroupOfStopsAtTheRecordAndByteLimits(t *testing.T) {
	t.Parallel()
	add := func(objects int, bytes int64) *manifestReq {
		return &manifestReq{add: &pendingAdd{entry: midx.Entry{Objects: objects, Bytes: bytes}}}
	}
	if got := groupOf([]*manifestReq{add(10, 1), add(inlineMaxObjects, 1), add(1, 1)}, 0); len(got) != 1 {
		t.Errorf("a group over the record limit has %d adds; want the first only", len(got))
	}
	if got := groupOf([]*manifestReq{add(1, 1), add(1, CompactMaxBytes), add(1, 1)}, 0); len(got) != 1 {
		t.Errorf("a group over the byte limit has %d adds; want the first only", len(got))
	}
	if got := groupOf([]*manifestReq{add(1, 1), add(1, 1), add(1, 1)}, 0); len(got) != 3 {
		t.Errorf("a small group has %d adds; want 3", len(got))
	}
	many := make([]*manifestReq, 40)
	for i := range many {
		many[i] = add(1, 100)
	}
	if got := groupOf(many, tailMaxPacks); len(got) != tailMaxPacks {
		t.Errorf("a group of small packs has %d adds; want the cap of %d", len(got), tailMaxPacks)
	}
}
