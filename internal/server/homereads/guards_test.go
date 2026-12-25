package homereads_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server/hometest"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/testserver"
)

// TestAGuardedBranchMovesBackOnlyWhenAnOperatorAcceptsIt covers a rewrite at the home that would pass as a new tip.
func TestAGuardedBranchMovesBackOnlyWhenAnOperatorAcceptsIt(t *testing.T) {
	t.Parallel()
	r := hometest.NewGuarded(t)
	one := r.Grow("one", "main")
	r.At("main", one)
	three := r.Grow("three", "main", r.Grow("two", "topic", one))
	if _, err := r.Reader().Refs(t.Context()); err != nil || !r.Holds(three) {
		t.Fatalf("a list with a branch that moved forward: %v, held %v", err, r.Holds(three))
	}
	r.At("main", three)
	side := r.Grow("side", "main", one)
	for range 2 {
		r.Refused("main", api.CodeHomeRefRewritten, "not_descended", three, side, "main")
	}
	if ref, err := r.Reader().Ref(t.Context(), "topic"); err != nil || ref.Commit == "" {
		t.Errorf("a read of another ref = %+v, %v", ref, err)
	}
	if _, err := r.Reader().Commit(t.Context(), three); err != nil {
		t.Errorf("a read of the accepted commit: %v", err)
	}
	r.Push(nil, "main", three)
	r.At("main", three)
	r.Push(nil, "main", side)

	accept := api.AcceptHomeRef{Ref: "main", From: one, To: side}
	hometest.FailsWith(t, r.Operator().AcceptHomeRef(t.Context(), hometest.Path, accept), 409, api.CodeGenerationConflict, map[string]string{"commit": three})
	accept.From = three
	hometest.FailsWith(t, client.New(r.Near.URL, client.StaticGrant(r.Near.MergeGrant(t, hometest.Repo)), client.WithBudget(0)).AcceptHomeRef(t.Context(), hometest.Path, accept), 403, api.CodeRepoForbidden, nil)
	r.Refused("main", api.CodeHomeRefRewritten, "not_descended", three, side, "main")
	if err := r.Operator().AcceptHomeRef(t.Context(), hometest.Path, accept); err != nil {
		t.Fatal(err)
	}
	r.At("main", side)
	entries, _, err := r.Operator().Audit(t.Context(), api.AuditFilter{}, "", 10)
	if err != nil || len(entries) != 2 || entries[0].Route != "home-ref-accept" || entries[0].Ref != "main" || entries[1].Route != "home-guards" || entries[0].Result != "accepted "+three+" "+side || entries[0].Repo != hometest.Repo || entries[0].Principal == "" {
		t.Errorf("audit = %+v, %v, want the guards and the accept", entries, err)
	}
}

// TestAFixedRefStaysAtItsFirstCommit covers a release tag that the home moves, or deletes and makes again.
func TestAFixedRefStaysAtItsFirstCommit(t *testing.T) {
	t.Parallel()
	r := hometest.NewGuarded(t)
	const tag, quoted = "refs/tags/v1;'$(x)", `'refs/tags/v1;'\''$(x)'`
	one := r.Grow("one", tag)
	r.At(tag, one)
	two := r.Grow("two", tag, one)
	r.Refused(tag, api.CodeHomeRefChanged, "fixed", one, two, quoted)
	home := client.New(r.Home.URL, client.StaticGrant(r.Home.MergeGrant(t, hometest.Repo)), client.WithBudget(0))
	cur, err := home.Ref(t.Context(), tag)
	if err != nil {
		t.Fatal(err)
	}
	if err := home.DeleteRef(t.Context(), tag, cur.Generation); err != nil {
		t.Fatal(err)
	}
	_, err = r.Reader().Ref(t.Context(), tag)
	hometest.FailsWith(t, err, 404, api.CodeNotFound, nil)
	if _, err := r.Reader().Refs(t.Context()); err != nil {
		t.Errorf("a list without the tag: %v", err)
	}
	r.Push(nil, tag, two)
	r.Refused(tag, api.CodeHomeRefChanged, "fixed", one, two, quoted)
	if err := r.Operator().AcceptHomeRef(t.Context(), hometest.Path, api.AcceptHomeRef{Ref: tag, From: one, To: two}); err != nil {
		t.Fatal(err)
	}
	r.At(tag, two)
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		_, _ = io.WriteString(w, `{"name":"free","commit":"`+one+`","generation":1}`)
		return true
	})
	_, err = r.Reader().Ref(t.Context(), tag)
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "failed"})
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		_, _ = fmt.Fprintf(w, `{"refs":[{"name":%q,"commit":%q,"generation":1},{"name":%q,"commit":%q,"generation":1}]}`, tag, two, tag, one)
		return true
	})
	_, err = r.Reader().Refs(t.Context())
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "failed"})
}

// TestAWalkThatCannotEndIsNotARewrite covers a branch that moved far, a copy that still runs, and a new tip that a node
// stored here without its parent, and a merge that fills the walk before its last branch.
func TestAWalkThatCannotEndIsNotARewrite(t *testing.T) {
	t.Parallel()
	r := hometest.NewGuarded(t, testserver.WithLimits(testserver.Limits{AncestorWalk: 4}))
	one := r.Grow("one", "main")
	r.At("main", one)
	two := r.Grow("two", "side", one)
	objs, three := hometest.CommitOn("three", two)
	r.Push(objs, "main", three)
	node := client.New(r.Near.URL, client.StaticGrant(r.Near.NodeGrant(t, "ws1", 1, hometest.Repo)), client.WithBudget(0))
	if _, err := r.Operator().Claim(t.Context(), "ws1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: hometest.Repo}); err != nil {
		t.Fatal(err)
	}
	if _, err := node.PutObjects(t.Context(), []client.Object{{Type: "blob", Data: objs[0].Data}, {Type: "tree", Data: objs[1].Data}, {Type: "commit", Data: objs[2].Data}}); err != nil {
		t.Fatal(err)
	}
	if !r.Holds(three) || r.Holds(two) {
		t.Fatal("the test needs the new tip here and its parent only at the home")
	}
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		return q.URL.Path == "/v1/vcs/copy" && hometest.AnswerNothing(w, q)
	})
	_, err := r.Reader().Ref(t.Context(), "main")
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"home": "east", "reason": "failed"})
	r.Set(nil)
	r.At("main", three)

	left, leftSHA := hometest.CommitOn("left")
	right, rightSHA := hometest.CommitOn("right")
	wide, wideSHA := hometest.CommitOn("wide", leftSHA, rightSHA)
	near, nearSHA := hometest.CommitOn("near", three)
	merge, merged := hometest.CommitOn("merge", wideSHA, nearSHA)
	r.Push(slices.Concat(left, right, wide, near, merge), "main", merged)
	r.At("main", merged)

	far := merged
	var line []gitpack.Object
	for i := range 6 {
		add, sha := hometest.CommitOn(fmt.Sprint("far", i), far)
		line, far = append(line, add...), sha
	}
	r.Push(line, "main", far)
	r.Refused("main", api.CodeHomeRefRewritten, "unproven", merged, far, "main")
	if err := r.Operator().AcceptHomeRef(t.Context(), hometest.Path, api.AcceptHomeRef{Ref: "main", From: merged, To: far}); err != nil {
		t.Fatal(err)
	}
	r.At("main", far)
}

// TestAReplicaThatAcceptsANewerTipMakesNoRewrite covers a read that gets its answer from the home just before another
// replica accepts a newer tip.
func TestAReplicaThatAcceptsANewerTipMakesNoRewrite(t *testing.T) {
	t.Parallel()
	r := hometest.NewGuarded(t)
	one := r.Grow("one", "main")
	r.At("main", one)
	two := r.Grow("two", "main", one)
	objs, three := hometest.CommitOn("three", two)
	raced := false
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		if raced || q.URL.Path != "/v1/vcs/refs/main" {
			return false
		}
		raced = true
		r.Forward(w, q, nil)
		r.Push(objs, "main", three)
		if err := testhook.Of(r.Near).Meta.MoveHomeRef(q.Context(), meta.HomeRefMove{Repo: hometest.Repo, Name: "main", Old: one, Commit: three}, nil); err != nil {
			t.Error(err)
		}
		return true
	})
	if ref, err := r.Reader().Ref(t.Context(), "main"); err != nil || ref.Commit != three {
		t.Errorf("main = %+v, %v, want the tip that the other replica accepted, %s", ref, err, three)
	}
	r.Set(nil)
	r.At("main", three)
}

// TestAChangeOfTheGuardsHoldsForAReadThatRuns covers a branch that becomes fixed while a read waits for the home.
func TestAChangeOfTheGuardsHoldsForAReadThatRuns(t *testing.T) {
	t.Parallel()
	r := hometest.NewGuarded(t)
	one := r.Grow("one", "main")
	r.At("main", one)
	two := r.Grow("two", "main", one)
	changed := false
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		if !changed {
			changed = true
			if err := r.Operator().SetHomeGuards(q.Context(), hometest.Path, api.HomeGuards{Fixed: []string{"main"}}); err != nil {
				t.Error(err)
			}
		}
		return false
	})
	r.Refused("main", api.CodeHomeRefChanged, "fixed", one, two, "main")
}

type brokenRepos struct {
	meta.Store
	broken atomic.Bool
}

func (b *brokenRepos) Repo(ctx context.Context, path string) (meta.Repo, error) {
	if b.broken.Load() {
		return meta.Repo{}, errors.New("the database is away")
	}
	return b.Store.Repo(ctx, path)
}

// TestAFailedReadOfTheRepoRowIsNoMissingCommit covers a database that fails between the read here and the look for the
// home. A 404 or a refusal would tell the caller to stop.
func TestAFailedReadOfTheRepoRowIsNoMissingCommit(t *testing.T) {
	t.Parallel()
	db, err := sqlite.Open(t.Context(), sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store := &brokenRepos{Store: db}
	r := hometest.NewOn(t, testserver.WithMeta(store))
	if _, err := r.Operator().Claim(t.Context(), "ws1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: hometest.Repo}); err != nil {
		t.Fatal(err)
	}
	node := client.New(r.Near.URL, client.StaticGrant(r.Near.NodeGrant(t, "ws1", 1, hometest.Repo)), client.WithBudget(0))
	store.broken.Store(true)
	_, err = node.Ref(t.Context(), "main")
	hometest.FailsWith(t, err, 500, api.CodeInternal, nil)
	_, err = node.Commit(t.Context(), strings.Repeat("a", 40))
	hometest.FailsWith(t, err, 500, api.CodeInternal, nil)
}

// hookedRepos runs hook in the read of a row that brings left to zero.
type hookedRepos struct {
	meta.Store
	left atomic.Int32
	hook func()
}

func (h *hookedRepos) Repo(ctx context.Context, path string) (meta.Repo, error) {
	if h.left.Add(-1) == 0 {
		h.hook()
	}
	return h.Store.Repo(ctx, path)
}

// TestAReadHasTheCommitOfACopyThatEndsAfterItsMiss covers a copy that ends between the first read here and the look for
// what this server lacks. A 200 with no body would hide the miss.
func TestAReadHasTheCommitOfACopyThatEndsAfterItsMiss(t *testing.T) {
	t.Parallel()
	db, err := sqlite.Open(t.Context(), sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store := &hookedRepos{Store: db}
	r := hometest.NewOn(t, testserver.WithMeta(store))
	one := r.Line(1, "")
	store.hook = func() {
		if _, err := r.Reader().Commit(t.Context(), one); err != nil {
			t.Error(err)
		}
	}
	// The check of the grant reads the row first, and the look for the home reads it second.
	store.left.Store(2)
	if got, err := r.Reader().Commit(t.Context(), one); err != nil || got.Tree == "" {
		t.Errorf("commit = %+v, %v", got, err)
	}
	if store.left.Load() > 0 {
		t.Error("the read did not look for the home")
	}
}
