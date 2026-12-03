package store

import "testing"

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
