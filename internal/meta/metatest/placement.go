package metatest

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"go.majorcontext.com/motte/meta"
)

func claimAs(t *testing.T, s meta.Store, epoch, placement uint64, node string) meta.Workspace {
	t.Helper()
	w, err := s.ClaimAs(ctx, "ws1", meta.Claim{Epoch: epoch, Placement: placement, Node: node, Owner: "o1", Repo: repoText})
	ok(t, err)
	return w
}

func placementOrder(t *testing.T, s meta.Store) {
	for i, c := range []struct {
		epoch, placement uint64
		node             string
		want             meta.Workspace
	}{
		{1, 0, "", meta.Workspace{Epoch: 1}},
		{1, 2, "", meta.Workspace{Epoch: 1, Placement: 2}},
		{1, 0, "", meta.Workspace{Epoch: 1, Placement: 2}},
		{1, 2, "n1", meta.Workspace{Epoch: 1, Placement: 2, Node: "n1"}},
		{1, 2, "n1", meta.Workspace{Epoch: 1, Placement: 2, Node: "n1"}},
		{1, 2, "n2", meta.Workspace{Epoch: 1, Placement: 2, Node: "n1"}},
		{1, 2, "", meta.Workspace{Epoch: 1, Placement: 2, Node: "n1"}},
		{1, 0, "", meta.Workspace{Epoch: 1, Placement: 2, Node: "n1"}},
		{1, 1, "n2", meta.Workspace{Epoch: 1, Placement: 2, Node: "n1"}},
		{1, 3, "", meta.Workspace{Epoch: 1, Placement: 3}},
		{1, 4, "n2", meta.Workspace{Epoch: 1, Placement: 4, Node: "n2"}},
		{2, 1, "", meta.Workspace{Epoch: 2, Placement: 1}},
		{1, 9, "n1", meta.Workspace{Epoch: 2, Placement: 1}},
		{2, 1, "n1", meta.Workspace{Epoch: 2, Placement: 1, Node: "n1"}},
		{3, 0, "", meta.Workspace{Epoch: 3}},
	} {
		if got := claimAs(t, s, c.epoch, c.placement, c.node); got != c.want {
			t.Fatalf("claim %d (%d, %d, %q) = %+v, want %+v", i, c.epoch, c.placement, c.node, got, c.want)
		}
	}
	claimAs(t, s, 4, 1, "n1")
	ok(t, live(s, 4, repoText))
	for _, c := range []struct {
		at   meta.Place
		want error
	}{
		{meta.Place{Placement: 1}, nil},
		{meta.Place{Placement: 1, Node: "n1"}, nil},
		{meta.Place{Placement: 1, Node: "n2"}, meta.ErrBoundElsewhere},
		{meta.Place{Placement: 2, Node: "n1"}, meta.ErrClaimLost},
	} {
		is(t, live(s.At(c.at), 4, repoText), c.want)
	}
	claimAs(t, s, 4, 2, "")
	second := s.At(meta.Place{Placement: 2, Node: "n1"})
	is(t, live(second, 4, repoText), meta.ErrNotBound)
	is(t, s.At(meta.Place{Placement: 1, Node: "n1"}).Bind(ctx, "ws1", 4, repoText), meta.ErrClaimLost)
	is(t, second.Bind(ctx, "ws1", 3, repoText), meta.ErrClaimLost)
	is(t, second.Bind(ctx, "ws1", 4, "gh:acme/other"), meta.ErrWrongRepo)
	is(t, second.Bind(ctx, "ws2", 4, repoText), meta.ErrNotFound)
	is(t, live(second, 4, repoText), meta.ErrNotBound)
	for range 2 {
		ok(t, second.Bind(ctx, "ws1", 4, repoText))
	}
	is(t, s.At(meta.Place{Placement: 2, Node: "n2"}).Bind(ctx, "ws1", 4, repoText), meta.ErrBoundElsewhere)
	if f, err := second.Live(ctx, "ws1", 4, repoText); err != nil || f.Placement != 2 || f.Node != "n1" {
		t.Errorf("Live after the bind = %+v, %v", f, err)
	}
}

// earlierPlacementNeverWrites reaches the write statements as a request that passed Live before a claim with a higher
// placement would.
func earlierPlacementNeverWrites(t *testing.T, s meta.Store) {
	claimAs(t, s, 1, 1, "")
	first := s.At(meta.Place{Placement: 1})
	ref, err := first.SwapRef(ctx, "ws1", 1, repoText, "keep", 0, commitA)
	ok(t, err)
	claimAs(t, s, 1, 2, "")
	_, err = first.SwapOpHeads(ctx, "ws1", 1, repoText, 0, []string{opB})
	is(t, err, meta.ErrClaimLost)
	second := s.At(meta.Place{Placement: 2})
	heads, err := second.SwapOpHeads(ctx, "ws1", 1, repoText, 0, []string{opA})
	ok(t, err)
	_, err = first.SwapRef(ctx, "ws1", 1, repoText, "new", 0, commitA)
	is(t, err, meta.ErrClaimLost)
	_, err = first.SwapRef(ctx, "ws1", 1, repoText, "keep", ref.Generation, commitB)
	is(t, err, meta.ErrClaimLost)
	is(t, first.DeleteRef(ctx, "ws1", 1, repoText, "keep", ref.Generation), meta.ErrClaimLost)
	_, err = first.SwapOpHeads(ctx, "ws1", 1, repoText, heads.Generation, []string{opB})
	is(t, err, meta.ErrClaimLost)
	is(t, first.Report(ctx, "ws1", 1, repoText, 1, "", opA, commitA), meta.ErrClaimLost)
	_, err = first.PutLayer(ctx, "ws1", 1, repoText, meta.Layer{Key: "k1", Tree: commitA})
	is(t, err, meta.ErrClaimLost)
	_, err = s.PutLayer(ctx, "ws1", 1, repoText, meta.Layer{Key: "chunked", Tree: commitA})
	ok(t, err)
	c := putChunks(t, s, 1)[0]
	_, err = first.ClaimLayerChunks(ctx, "ws1", 1, repoText, "chunked", time.Minute)
	is(t, err, meta.ErrClaimLost)
	_, err = first.PutLayerChunk(ctx, "ws1", 1, repoText, layerChunk(0))
	is(t, err, meta.ErrClaimLost)
	_, err = first.RenewLayerChunk(ctx, "ws1", 1, repoText, c)
	is(t, err, meta.ErrClaimLost)
	_, err = first.PutLayerChunkList(ctx, "ws1", 1, repoText, "chunked", "", []string{c})
	is(t, err, meta.ErrClaimLost)
	if got, err := s.Refs(ctx, repoText); err != nil || len(got) != 1 || got[0].Commit != commitA {
		t.Errorf("refs = %+v, %v after refused writes", got, err)
	}

	ok(t, second.Report(ctx, "ws1", 1, repoText, 1, "", opA, commitA))
	_, err = second.PutLayer(ctx, "ws1", 1, repoText, meta.Layer{Key: "k1", Tree: commitA})
	ok(t, err)
	if got, err := second.ClaimLayerChunks(ctx, "ws1", 1, repoText, "chunked", time.Minute); err != nil || got != meta.ChunksYours {
		t.Errorf("chunk claim of the current placement = %v, %v", got, err)
	}
	_, err = second.PutLayerChunk(ctx, "ws1", 1, repoText, layerChunk(0))
	ok(t, err)
	_, err = second.RenewLayerChunk(ctx, "ws1", 1, repoText, c)
	ok(t, err)
	_, err = second.PutLayerChunkList(ctx, "ws1", 1, repoText, "chunked", "", []string{c})
	ok(t, err)
	_, err = second.SwapOpHeads(ctx, "ws1", 1, repoText, heads.Generation, []string{opB})
	ok(t, err)
	ref, err = second.SwapRef(ctx, "ws1", 1, repoText, "keep", ref.Generation, commitB)
	ok(t, err)
	ok(t, second.DeleteRef(ctx, "ws1", 1, repoText, "keep", ref.Generation))
	_, err = s.SwapRef(ctx, "ws1", 1, repoText, "keep", 0, commitA)
	ok(t, err)
}

func oneNodeBinds(t *testing.T, s meta.Store) {
	claimAs(t, s, 1, 1, "")
	bound := make([]string, racers)
	for i, err := range race(func(i int) error {
		if i%2 == 0 {
			return s.At(meta.Place{Placement: 1, Node: fmt.Sprintf("n%d", i)}).Bind(ctx, "ws1", 1, repoText)
		}
		w, err := s.ClaimAs(ctx, "ws1", meta.Claim{Epoch: 1, Placement: 1, Node: fmt.Sprintf("n%d", i), Owner: "o1", Repo: repoText})
		bound[i] = w.Node
		return err
	}) {
		switch {
		case err == nil && i%2 == 0:
			bound[i] = fmt.Sprintf("n%d", i)
		case !errors.Is(err, meta.ErrBoundElsewhere):
			ok(t, err)
		}
	}
	f, err := s.Live(ctx, "ws1", 1, repoText)
	ok(t, err)
	for i, n := range bound {
		if f.Node == "" || n != f.Node && (n != "" || i%2 == 1) {
			t.Errorf("writer %d saw the node %q, and the stored one is %q", i, n, f.Node)
		}
	}
}

func smallPlacement(t *testing.T, s SmallBackend) {
	claimAs(t, s, 1, 2, "")
	c := smallCommit("ws1", 1, 0, "c1")
	c.Placement = 1
	_, err := s.CommitSmall(ctx, c)
	is(t, err, meta.ErrClaimLost)
	if n := smallPending(t, s); n != 0 {
		t.Errorf("pending = %d after a refused commit, want 0", n)
	}
	c.Placement = 2
	_, err = s.CommitSmall(ctx, c)
	ok(t, err)
	_, err = s.CommitSmall(ctx, smallCommit("ws1", 1, 1, "c2"))
	ok(t, err)
}
