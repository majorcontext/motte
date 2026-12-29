package landroutes_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server/servertest"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/testserver"
)

func eachRunBackend(t *testing.T, fn func(t *testing.T, l *landEnv)) {
	t.Parallel()
	for name, opts := range map[string][]testserver.Option{"sqlite": nil, "postgres": {testserver.WithPostgres("")}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ts := testserver.Start(t, append(opts, testserver.WithRun())...)
			fn(t, newLandEnv(t, envOf(t, ts)))
		})
	}
}

func (l *landEnv) at(ref string, n int64) (api.PositionCommit, error) {
	return l.reader.PositionCommit(context.Background(), l.repo, ref, n)
}

func (l *landEnv) positionOf(ref, sha string) (api.CommitPosition, error) {
	return l.reader.CommitPosition(context.Background(), l.repo, ref, sha)
}

func (l *landEnv) eventually(ref, sha string) api.CommitPosition {
	l.t.Helper()
	return servertest.WaitForPosition(l.t, l.Server, l.repo, ref, sha)
}

func (l *landEnv) numbered(t *testing.T, patterns ...string) {
	t.Helper()
	if err := l.Client(l.operator()).SetProtectedRefs(context.Background(), l.repo, patterns); err != nil {
		t.Fatal(err)
	}
}

func TestLandOnANumberedRefAssignsPositionsAndTheLookupsAnswer(t *testing.T) {
	eachBackend(t, func(t *testing.T, l *landEnv) {
		var o objSet
		c1 := o.commit(map[string]string{"a": "1"}, "", "c1", l.root)
		c2 := o.commit(map[string]string{"a": "2"}, "", "c2", c1)
		o.upload(t, l.env, l.repo)
		l.numbered(t, "main")
		r, err := l.land(l.merge, "main", l.root, c2)
		if err != nil || r.Positions == nil || r.Positions.First != 2 || r.Positions.Last != 3 {
			t.Fatalf("land = %+v, %v; want positions 2..3 with the root numbered 1", r, err)
		}
		for n, sha := range map[int64]string{1: l.root, 2: c1, 3: c2} {
			if got, err := l.at("main", n); err != nil || got.SHA != sha {
				t.Errorf("position %d = %+v, %v, want %s", n, got, err, sha)
			}
		}
		if got, err := l.positionOf("main", c2); err != nil || got.N != 3 {
			t.Errorf("position of c2 = %+v, %v, want 3", got, err)
		}
		_, err = l.at("main", 4)
		refuses(t, err, client.ErrNotFound, 404)
		_, err = l.at("other", 1)
		refuses(t, err, client.ErrNotFound, 404)
		events, _, err := l.reader.Events(context.Background(), "", 100)
		if err != nil || len(events) == 0 {
			t.Fatal(events, err)
		}
		last := events[len(events)-1]
		if last.New != c2 || last.Position != 3 {
			t.Errorf("last event = %+v, want position 3 for c2", last)
		}
	})
}

func TestNumberedRefRefusesMergesNonFastForwardsAndDeletes(t *testing.T) {
	eachSharedBackend(t, func(t *testing.T, l *landEnv) {
		ctx := context.Background()
		var o objSet
		c1 := o.commit(map[string]string{"a": "1"}, "", "c1", l.root)
		side := o.commit(map[string]string{"b": "1"}, "", "side", l.root)
		mrg := o.commit(map[string]string{"a": "1", "b": "1"}, "", "merge", c1, side)
		o.upload(t, l.env, l.repo)
		l.numbered(t, "main")
		if _, err := l.land(l.merge, "main", l.root, c1); err != nil {
			t.Fatal(err)
		}
		gen := l.tip("main").Generation
		_, err := l.merge.SwapRef(ctx, "main", gen, mrg)
		refuses(t, err, client.ErrNotFastForward, 409)
		_, err = l.merge.SwapRef(ctx, "main", gen, side)
		refuses(t, err, client.ErrNotFastForward, 409)
		refuses(t, l.merge.DeleteRef(ctx, "main", gen), client.ErrNotFastForward, 409)
		if got := l.tip("main"); got.Commit != c1 || got.Generation != gen {
			t.Errorf("main = %+v, want it unmoved at %s", got, c1)
		}
	})
}

func TestAProtectedRefTakesNoNewCommitThatALandRefuses(t *testing.T) {
	eachSharedBackend(t, func(t *testing.T, l *landEnv) {
		ctx := context.Background()
		one, two, three := strings.Repeat("1", 40), strings.Repeat("2", 40), strings.Repeat("3", 40)
		var o objSet
		open := o.commit(map[string]string{"a": "1"}, "jj:trees "+one+" "+two+" "+three+"\n", "open", l.root)
		above := o.commit(map[string]string{"a": "2"}, "", "above", open)
		name := o.commit(map[string]string{"n/.git/config": "1"}, "", "name", l.root)
		kept := o.commit(map[string]string{"n/.git/config": "1", "a": "1"}, "", "kept", name)
		first := o.commit(map[string]string{"a": "1"}, "jj:trees "+one+" "+two+" "+three+"\n", "first")
		second := o.commit(map[string]string{"a": "2"}, "", "second", first)
		o.upload(t, l.env, l.repo)
		for ref, c := range map[string]string{"free": above, "old": open, "names": name, "first": first} {
			if _, err := l.merge.SwapRef(ctx, ref, 0, c); err != nil {
				t.Fatalf("a ref that is not protected at %s: %v", c, err)
			}
		}
		l.numbered(t, "main", "old", "names", "first", "release/*")
		gen := l.tip("main").Generation
		for _, c := range []string{open, above, name} {
			_, err := l.merge.SwapRef(ctx, "main", gen, c)
			refuses(t, err, client.ErrObjectInvalid, 400)
		}
		_, err := l.merge.SwapRef(ctx, "release/1", 0, open)
		refuses(t, err, client.ErrObjectInvalid, 400)
		for ref, c := range map[string]string{"old": above, "names": kept, "first": second} {
			if _, err := l.merge.SwapRef(ctx, ref, l.tip(ref).Generation, c); err != nil {
				t.Errorf("a protected ref whose tip has the old entry moves on: %v", err)
			}
		}
		if _, err := l.merge.SwapRef(ctx, "release/2", 0, first); err != nil {
			t.Errorf("a new protected ref at a commit that another one has: %v", err)
		}
		if got := l.tip("main"); got.Commit != l.root {
			t.Errorf("main = %+v, want it unmoved", got)
		}
	})
}

// movingMeta runs moved after the next read of a ref.
type movingMeta struct {
	meta.Store
	moved atomic.Pointer[func()]
}

func (m *movingMeta) Ref(ctx context.Context, repo, name string) (meta.Ref, error) {
	ref, err := m.Store.Ref(ctx, repo, name)
	if f := m.moved.Swap(nil); f != nil {
		(*f)()
	}
	return ref, err
}

func TestAWriteOfAProtectedRefHoldsForTheRefThatItRead(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	m := &movingMeta{}
	l := newLandEnv(t, envOf(t, testserver.Start(t, testserver.WithMetaWrap(func(s meta.Store) meta.Store { m.Store = s; return m }))))
	var o objSet
	next := o.commit(map[string]string{"a": "1"}, "", "next", l.root)
	open := o.commit(map[string]string{"a": "2"}, "jj:trees "+next+" "+next+" "+next+"\n", "open", next)
	o.upload(t, l.env, l.repo)
	l.numbered(t, "main")
	move := func() {
		if _, err := l.merge.SwapRef(ctx, "main", l.tip("main").Generation, next); err != nil {
			t.Error(err)
		}
	}
	after := l.tip("main").Generation + 1
	m.moved.Store(&move)
	_, err := l.merge.SwapRef(ctx, "main", after, open)
	refuses(t, err, client.ErrGenerationConflict, 409)
	if got := l.tip("main"); got.Commit != next || got.Generation != after {
		t.Errorf("main = %+v, want %s at generation %d", got, next, after)
	}
}

func TestRefCreatedAtANumberedCommitRecordsItsBranchPoint(t *testing.T) {
	eachRunBackend(t, func(t *testing.T, l *landEnv) {
		var o objSet
		c1 := o.commit(map[string]string{"a": "1"}, "", "c1", l.root)
		o.upload(t, l.env, l.repo)
		l.numbered(t, "main", "release/*")
		if _, err := l.land(l.merge, "main", l.root, c1); err != nil {
			t.Fatal(err)
		}
		if _, err := l.merge.SwapRef(context.Background(), "release/1", 0, c1); err != nil {
			t.Fatal(err)
		}
		if got := l.eventually("release/1", c1); got.BranchedFrom == nil || *got.BranchedFrom != (api.BranchedFrom{Ref: "main", N: 2}) {
			t.Errorf("branched_from = %+v, want main at 2", got.BranchedFrom)
		}
	})
}

func TestBackfillNumbersTheFirstParentChainOfAnImportedHistory(t *testing.T) {
	eachRunBackend(t, func(t *testing.T, l *landEnv) {
		var o objSet
		c1 := o.commit(map[string]string{"a": "1"}, "", "c1", l.root)
		side := o.commit(map[string]string{"b": "1"}, "", "side", l.root)
		mrg := o.commit(map[string]string{"a": "1", "b": "1"}, "", "merge", c1, side)
		o.upload(t, l.env, l.repo)
		gen := l.tip("main").Generation
		if _, err := l.merge.SwapRef(context.Background(), "main", gen, mrg); err != nil {
			t.Fatal(err)
		}
		_, err := l.positionOf("main", mrg)
		refuses(t, err, client.ErrNotFound, 404)
		l.numbered(t, "main")
		if got := l.eventually("main", mrg); got.N != 3 {
			t.Errorf("position of the merge = %v, want 3 on the first-parent chain", got.N)
		}
		_, err = l.positionOf("main", side)
		refuses(t, err, client.ErrNotFound, 404)
	})
}

func TestBackfillNumbersACommitWithLateIdentityHeadersThatNoGraphHolds(t *testing.T) {
	eachRunBackend(t, func(t *testing.T, l *landEnv) {
		var o objSet
		tree := o.tree(map[string]string{"a": "1"})
		late := o.add(gitpack.Commit, []byte("tree "+tree+"\nparent "+l.root+"\ncommitter Grace <grace@example.com> 1600000001 +0200\nauthor Ada <ada@example.com> 1600000000 +0100\n\nlate\n"))
		var objs []client.Object
		for _, x := range o.objs {
			objs = append(objs, client.Object{Type: x.Type.String(), Data: x.Data})
		}
		l.want(l.claim("ws1", 1, l.repo), 200, "")
		if _, err := l.Client(l.nodeGrant("ws1", 1)).PutObjects(context.Background(), objs); err != nil {
			t.Fatal(err)
		}
		if _, err := l.merge.SwapRef(context.Background(), "main", l.tip("main").Generation, late); err != nil {
			t.Fatal(err)
		}
		l.numbered(t, "main")
		for range 3 {
			<-l.PositionPasses
		}
		if got, err := l.positionOf("main", late); err != nil || got.N != 2 {
			t.Errorf("position of the commit = %+v, %v, want 2: no graph holds a commit that the store received as an object", got, err)
		}
	})
}

func TestBackfillNumbersAMergeOfMoreParentsThanAGraphHoldsAndNoGraphHolds(t *testing.T) {
	eachRunBackend(t, func(t *testing.T, l *landEnv) {
		var o objSet
		tree := o.tree(map[string]string{"a": "1"})
		text := "tree " + tree + "\nparent " + l.root + "\n"
		for i := range 64 {
			text += "parent " + gitpack.Hash(gitpack.Blob, []byte(fmt.Sprint("side", i))).String() + "\n"
		}
		wide := o.add(gitpack.Commit, []byte(text+"author Ada <ada@example.com> 1600000000 +0100\ncommitter Grace <grace@example.com> 1600000001 +0200\n\nwide\n"))
		var objs []client.Object
		for _, x := range o.objs {
			objs = append(objs, client.Object{Type: x.Type.String(), Data: x.Data})
		}
		l.want(l.claim("ws1", 1, l.repo), 200, "")
		if _, err := l.Client(l.nodeGrant("ws1", 1)).PutObjects(context.Background(), objs); err != nil {
			t.Fatal(err)
		}
		if _, err := l.merge.SwapRef(context.Background(), "main", l.tip("main").Generation, wide); err != nil {
			t.Fatal(err)
		}
		l.numbered(t, "main")
		for range 3 {
			<-l.PositionPasses
		}
		if got, err := l.positionOf("main", wide); err != nil || got.N != 2 {
			t.Errorf("position of the merge = %+v, %v, want 2: its first-parent chain is the root and the merge", got, err)
		}
	})
}

func TestBackfillOfOneRefThatFailsDoesNotStopTheNextRefs(t *testing.T) {
	eachRunBackend(t, func(t *testing.T, l *landEnv) {
		ctx := context.Background()
		var o, lost objSet
		c1 := o.commit(map[string]string{"a": "1"}, "", "c1", l.root)
		gone := lost.commit(map[string]string{"a": "2"}, "", "gone", c1)
		o.upload(t, l.env, l.repo)
		if _, err := l.merge.SwapRef(ctx, "a-bad", 0, gone); err != nil {
			t.Fatal(err)
		}
		if _, err := l.merge.SwapRef(ctx, "main", l.tip("main").Generation, c1); err != nil {
			t.Fatal(err)
		}
		l.numbered(t, "a-bad", "main")
		for range 3 {
			<-l.PositionPasses
		}
		if got, err := l.positionOf("main", c1); err != nil || got.N != 2 {
			t.Errorf("position of c1 on main = %+v, %v, want 2: the ref a-bad that sorts first has a missing object", got, err)
		}
	})
}

func TestRemovingThePatternUnnumbersTheRefAndALargeRefMoveIsStaged(t *testing.T) {
	t.Parallel()
	const page = 8
	limits := testserver.WithLimits(testserver.Limits{PositionPage: page})
	for name, opts := range map[string][]testserver.Option{"sqlite": nil, "postgres": {testserver.WithPostgres("")}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ts := testserver.Start(t, append(opts, limits)...)
			l := newLandEnv(t, envOf(t, ts))
			var o objSet
			head := l.root
			for i := range page + 5 {
				head = o.commit(map[string]string{"a": "1"}, "", fmt.Sprint("c", i), head)
			}
			o.upload(t, l.env, l.repo)
			l.numbered(t, "main")
			if _, err := l.merge.SwapRef(context.Background(), "main", l.tip("main").Generation, head); err != nil {
				t.Fatal(err)
			}
			if got, err := l.at("main", page+6); err != nil || got.SHA != head {
				t.Errorf("last position = %+v, %v, want %s", got, err, head)
			}
			l.numbered(t)
			_, err := l.at("main", 1)
			refuses(t, err, client.ErrNotFound, 404)
		})
	}
}

func TestRebasedLandGivesItsNewCommitsThePositions(t *testing.T) {
	eachSharedBackend(t, func(t *testing.T, l *landEnv) {
		var o objSet
		a := o.commit(map[string]string{"a": "1"}, "", "a", l.root)
		b := o.commit(map[string]string{"b": "1"}, "", "b", l.root)
		o.upload(t, l.env, l.repo)
		l.numbered(t, "main")
		if _, err := l.land(l.merge, "main", l.root, a); err != nil {
			t.Fatal(err)
		}
		r, err := l.land(l.merge, "main", l.root, b)
		if err != nil || r.FastForward || r.Positions == nil || r.Positions.First != 3 || r.Positions.Last != 3 {
			t.Fatalf("land = %+v, %v; want a rebase at position 3", r, err)
		}
		if got, err := l.at("main", 3); err != nil || got.SHA != r.Tip {
			t.Errorf("position 3 = %+v, %v, want the rebased tip %s", got, err, r.Tip)
		}
	})
}

func TestPatternRemovalAndReMatchContinueOrRestartTheNumbers(t *testing.T) {
	eachRunBackend(t, func(t *testing.T, l *landEnv) {
		ctx := context.Background()
		var o objSet
		c1 := o.commit(map[string]string{"a": "1"}, "", "c1", l.root)
		c2 := o.commit(map[string]string{"a": "2"}, "", "c2", c1)
		x := o.commit(map[string]string{"x": "1"}, "", "x", l.root)
		o.upload(t, l.env, l.repo)
		l.numbered(t, "main")
		if _, err := l.land(l.merge, "main", l.root, c1); err != nil {
			t.Fatal(err)
		}
		l.numbered(t)
		if _, err := l.merge.SwapRef(ctx, "main", l.tip("main").Generation, c2); err != nil {
			t.Fatal(err)
		}
		if _, err := l.at("main", 2); !errors.Is(err, client.ErrNotFound) {
			t.Fatalf("lookup while unnumbered = %v, want not found", err)
		}
		l.numbered(t, "main")
		if got := l.eventually("main", c2); got.N != 3 {
			t.Errorf("c2 after a re-match = %d, want 3: the numbers continue from the stored top", got.N)
		}
		if got, err := l.at("main", 2); err != nil || got.SHA != c1 {
			t.Errorf("position 2 = %+v, %v, want c1 kept", got, err)
		}
		l.numbered(t)
		if _, err := l.merge.SwapRef(ctx, "main", l.tip("main").Generation, x); err != nil {
			t.Fatal(err)
		}
		l.numbered(t, "main")
		if got := l.eventually("main", x); got.N != 2 {
			t.Errorf("x after a rewrite = %d, want 2: the rows restart at 1", got.N)
		}
		if _, err := l.positionOf("main", c1); !errors.Is(err, client.ErrNotFound) {
			t.Errorf("c1 after a rewrite = %v, want not found", err)
		}
	})
}

func TestMissingObjectsRefuseAWriteOfANumberedRef(t *testing.T) {
	eachSharedBackend(t, func(t *testing.T, l *landEnv) {
		ctx := context.Background()
		var o objSet
		c1 := o.commit(map[string]string{"a": "1"}, "", "c1", l.root)
		o.upload(t, l.env, l.repo)
		var lost objSet
		c2 := lost.commit(map[string]string{"a": "2"}, "", "c2", c1)
		c3 := lost.commit(map[string]string{"a": "3"}, "", "c3", c2)
		l.numbered(t, "main")
		if _, err := l.land(l.merge, "main", l.root, c1); err != nil {
			t.Fatal(err)
		}
		before := l.tip("main")
		_, err := l.merge.SwapRef(ctx, "main", before.Generation, c3)
		refuses(t, err, client.ErrNotFound, 404)
		var ce *client.Error
		if !errors.As(err, &ce) || !strings.Contains(ce.Message, "missing") {
			t.Errorf("error = %v, want a message that says an object is missing", err)
		}
		if got := l.tip("main"); got != before {
			t.Errorf("main = %+v, want %+v unmoved", got, before)
		}
		if _, err := l.at("main", 3); !errors.Is(err, client.ErrNotFound) {
			t.Errorf("position 3 = %v, want none", err)
		}
		if _, err := l.merge.SwapRef(ctx, "feature", 0, c3); err != nil {
			t.Errorf("an unnumbered ref: %v", err)
		}
	})
}

// hookMeta runs hook before the next read of a top, and records the answer of each ClearPositions.
type hookMeta struct {
	meta.Store
	hook    atomic.Pointer[func()]
	cleared atomic.Int64
	mu      sync.Mutex
	seq     []string
}

func (h *hookMeta) note(what string) {
	h.mu.Lock()
	h.seq = append(h.seq, what)
	h.mu.Unlock()
}

func (h *hookMeta) AppendPositions(ctx context.Context, repo, ref, owner string, now time.Time, after string, shas []string) (bool, error) {
	if len(shas) > 0 {
		h.note("append:" + shas[len(shas)-1])
	}
	return h.Store.AppendPositions(ctx, repo, ref, owner, now, after, shas)
}

func (h *hookMeta) ReleaseLandLease(ctx context.Context, repo, ref, owner string) error {
	h.note("release")
	return h.Store.ReleaseLandLease(ctx, repo, ref, owner)
}

func (h *hookMeta) PositionTop(ctx context.Context, repo, ref string) (meta.Top, error) {
	if f := h.hook.Swap(nil); f != nil {
		(*f)()
	}
	return h.Store.PositionTop(ctx, repo, ref)
}

func (h *hookMeta) ClearPositions(ctx context.Context, repo, ref, owner string, now time.Time, tip, top string) (bool, error) {
	cleared, err := h.Store.ClearPositions(ctx, repo, ref, owner, now, tip, top)
	if cleared {
		h.cleared.Add(1)
	}
	return cleared, err
}

func TestBackfillKeepsThePositionsOfAWriteThatMovesTheRefBetweenItsReads(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]testserver.Option{"sqlite": nil, "postgres": {testserver.WithPostgres("")}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := &hookMeta{}
			ts := testserver.Start(t, append(opts, testserver.WithRun(), testserver.WithMetaWrap(func(s meta.Store) meta.Store { h.Store = s; return h }))...)
			l := newLandEnv(t, envOf(t, ts))
			var o objSet
			c1 := o.commit(map[string]string{"a": "1"}, "", "c1", l.root)
			c2 := o.commit(map[string]string{"a": "2"}, "", "c2", c1)
			o.upload(t, l.env, l.repo)
			l.numbered(t, "main")
			if _, err := l.land(l.merge, "main", l.root, c1); err != nil {
				t.Fatal(err)
			}
			moved := make(chan error, 1)
			move := func() {
				_, err := l.merge.SwapRef(context.Background(), "main", l.tip("main").Generation, c2)
				moved <- err
			}
			h.hook.Store(&move)
			if err := <-moved; err != nil {
				t.Fatal(err)
			}
			for range 3 {
				<-l.PositionPasses
			}
			if got := h.cleared.Load(); got != 0 {
				t.Errorf("the backfill cleared the rows %d times, want none: a write numbered c2 after the backfill read the ref", got)
			}
			for n, sha := range map[int64]string{1: l.root, 2: c1, 3: c2} {
				if got, err := l.at("main", n); err != nil || got.SHA != sha {
					t.Errorf("position %d = %+v, %v, want %s", n, got, err, sha)
				}
			}
		})
	}
}

func TestBackfillNumbersCommitsThatAMergeWriteUploadsDuringThePass(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]testserver.Option{"sqlite": nil, "postgres": {testserver.WithPostgres("")}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			h := &hookMeta{}
			ts := testserver.Start(t, append(opts, testserver.WithRun(), testserver.WithMetaWrap(func(s meta.Store) meta.Store { h.Store = s; return h }))...)
			l := newLandEnv(t, envOf(t, ts))
			var first, later objSet
			c1 := first.commit(map[string]string{"a": "1"}, "", "c1", l.root)
			c2 := later.commit(map[string]string{"a": "2"}, "", "c2", c1)
			first.upload(t, l.env, l.repo)
			if _, err := l.merge.SwapRef(context.Background(), "main", l.tip("main").Generation, c1); err != nil {
				t.Fatal(err)
			}
			moved := make(chan error, 1)
			move := func() {
				later.upload(t, l.env, l.repo)
				_, err := l.merge.SwapRef(context.Background(), "main", l.tip("main").Generation, c2)
				moved <- err
			}
			h.hook.Store(&move)
			l.numbered(t, "main")
			if err := <-moved; err != nil {
				t.Fatal(err)
			}
			if got := l.eventually("main", c2); got.N != 3 {
				t.Fatalf("position of c2 = %d, want 3", got.N)
			}
			h.mu.Lock()
			defer h.mu.Unlock()
			released := slices.Index(h.seq, "release")
			if at := slices.Index(h.seq, "append:"+c2); at < 0 || released >= 0 && at > released {
				t.Errorf("sequence = %v, want the append that ends at c2 before the first release: the pass that moved the ref numbers the new commits", h.seq)
			}
		})
	}
}

func TestLookupAnswersAServerErrorWhenTheTipCannotBeRead(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string][]testserver.Option{"sqlite": nil, "postgres": {testserver.WithPostgres("")}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var fail atomic.Bool
			faults := testserver.Faults{BucketGet: func(context.Context, string) error {
				if fail.Load() {
					return errors.New("bucket down")
				}
				return nil
			}}
			ts := testserver.Start(t, append(opts, testserver.WithFaults(faults))...)
			l := newLandEnv(t, envOf(t, ts))
			var o objSet
			c1 := o.commit(map[string]string{"a": "1"}, "", "c1", l.root)
			o.upload(t, l.env, l.repo)
			if _, err := l.merge.SwapRef(context.Background(), "main", l.tip("main").Generation, c1); err != nil {
				t.Fatal(err)
			}
			l.numbered(t, "main")
			fail.Store(true)
			defer fail.Store(false)
			_, err := l.positionOf("main", c1)
			var ce *client.Error
			if !errors.As(err, &ce) || ce.Status < 500 {
				t.Errorf("lookup with an unreadable bucket = %v, want a server error and no 404", err)
			}
		})
	}
}
