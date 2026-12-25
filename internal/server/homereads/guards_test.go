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
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/testserver"
)

func newGuardedRig(t *testing.T, opts ...testserver.Option) *rig {
	t.Helper()
	r := newRig(t, opts...)
	if err := r.operator().SetHomeGuards(t.Context(), path, api.HomeGuards{Forward: []string{"main"}, Fixed: []string{"refs/tags/*"}}); err != nil {
		t.Fatal(err)
	}
	return r
}

// at requires that a read of ref gives commit, and that the list names it too.
func (r *rig) at(ref, commit string) {
	r.t.Helper()
	got, err := r.reader().Ref(r.t.Context(), ref)
	if err != nil || got.Commit != commit {
		r.t.Fatalf("%s = %+v, %v, want %s", ref, got, err, commit)
	}
	refs, err := r.reader().Refs(r.t.Context())
	got.Home = ""
	for _, l := range refs {
		if l == got {
			return
		}
	}
	r.t.Fatalf("list = %+v, %v, want %+v in it", refs, err, got)
}

// refused requires that a read of ref and the list both refuse the move of ref.
func (r *rig) refused(ref string, code api.Code, reason, from, to, name string) {
	r.t.Helper()
	command := fmt.Sprintf("motte repo accept --from %s --to %s -- %s %s", from, to, path, name)
	want := map[string]string{"home": "east", "ref": ref, "from": from, "to": to, "reason": reason, "accept": command}
	_, err := r.reader().Ref(r.t.Context(), ref)
	failsWith(r.t, err, 409, code, want)
	if !strings.HasSuffix(err.Error(), command) {
		r.t.Errorf("message = %q, want the command at its end", err)
	}
	_, err = r.reader().Refs(r.t.Context())
	failsWith(r.t, err, 409, code, want)
}

func (r *rig) grow(content, ref string, parents ...string) string {
	r.t.Helper()
	objs, sha := commitOn(content, parents...)
	r.push(objs, ref, sha)
	return sha
}

// TestAGuardedBranchMovesBackOnlyWhenAnOperatorAcceptsIt covers a rewrite at the home that would pass as a new tip.
func TestAGuardedBranchMovesBackOnlyWhenAnOperatorAcceptsIt(t *testing.T) {
	t.Parallel()
	r := newGuardedRig(t)
	one := r.grow("one", "main")
	r.at("main", one)
	three := r.grow("three", "main", r.grow("two", "topic", one))
	if _, err := r.reader().Refs(t.Context()); err != nil || !r.holds(three) {
		t.Fatalf("a list with a branch that moved forward: %v, held %v", err, r.holds(three))
	}
	r.at("main", three)
	side := r.grow("side", "main", one)
	for range 2 {
		r.refused("main", api.CodeHomeRefRewritten, "not_descended", three, side, "main")
	}
	if ref, err := r.reader().Ref(t.Context(), "topic"); err != nil || ref.Commit == "" {
		t.Errorf("a read of another ref = %+v, %v", ref, err)
	}
	if _, err := r.reader().Commit(t.Context(), three); err != nil {
		t.Errorf("a read of the accepted commit: %v", err)
	}
	r.push(nil, "main", three)
	r.at("main", three)
	r.push(nil, "main", side)

	accept := api.AcceptHomeRef{Ref: "main", From: one, To: side}
	failsWith(t, r.operator().AcceptHomeRef(t.Context(), path, accept), 409, api.CodeGenerationConflict, map[string]string{"commit": three})
	accept.From = three
	failsWith(t, client.New(r.near.URL, client.StaticGrant(r.near.MergeGrant(t, repo)), client.WithBudget(0)).AcceptHomeRef(t.Context(), path, accept), 403, api.CodeRepoForbidden, nil)
	r.refused("main", api.CodeHomeRefRewritten, "not_descended", three, side, "main")
	if err := r.operator().AcceptHomeRef(t.Context(), path, accept); err != nil {
		t.Fatal(err)
	}
	r.at("main", side)
	entries, _, err := r.operator().Audit(t.Context(), api.AuditFilter{}, "", 10)
	if err != nil || len(entries) != 2 || entries[0].Route != "home-ref-accept" || entries[0].Ref != "main" || entries[1].Route != "home-guards" || entries[0].Result != "accepted "+three+" "+side || entries[0].Repo != repo || entries[0].Principal == "" {
		t.Errorf("audit = %+v, %v, want the guards and the accept", entries, err)
	}
}

// TestAFixedRefStaysAtItsFirstCommit covers a release tag that the home moves, or deletes and makes again.
func TestAFixedRefStaysAtItsFirstCommit(t *testing.T) {
	t.Parallel()
	r := newGuardedRig(t)
	const tag, quoted = "refs/tags/v1;'$(x)", `'refs/tags/v1;'\''$(x)'`
	one := r.grow("one", tag)
	r.at(tag, one)
	two := r.grow("two", tag, one)
	r.refused(tag, api.CodeHomeRefChanged, "fixed", one, two, quoted)
	home := client.New(r.home.URL, client.StaticGrant(r.home.MergeGrant(t, repo)), client.WithBudget(0))
	cur, err := home.Ref(t.Context(), tag)
	if err != nil {
		t.Fatal(err)
	}
	if err := home.DeleteRef(t.Context(), tag, cur.Generation); err != nil {
		t.Fatal(err)
	}
	_, err = r.reader().Ref(t.Context(), tag)
	failsWith(t, err, 404, api.CodeNotFound, nil)
	if _, err := r.reader().Refs(t.Context()); err != nil {
		t.Errorf("a list without the tag: %v", err)
	}
	r.push(nil, tag, two)
	r.refused(tag, api.CodeHomeRefChanged, "fixed", one, two, quoted)
	if err := r.operator().AcceptHomeRef(t.Context(), path, api.AcceptHomeRef{Ref: tag, From: one, To: two}); err != nil {
		t.Fatal(err)
	}
	r.at(tag, two)
	r.set(func(w http.ResponseWriter, q *http.Request) bool {
		_, _ = io.WriteString(w, `{"name":"free","commit":"`+one+`","generation":1}`)
		return true
	})
	_, err = r.reader().Ref(t.Context(), tag)
	failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "failed"})
	r.set(func(w http.ResponseWriter, q *http.Request) bool {
		_, _ = fmt.Fprintf(w, `{"refs":[{"name":%q,"commit":%q,"generation":1},{"name":%q,"commit":%q,"generation":1}]}`, tag, two, tag, one)
		return true
	})
	_, err = r.reader().Refs(t.Context())
	failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "failed"})
}

// TestAWalkThatCannotEndIsNotARewrite covers a branch that moved far, a copy that still runs, and a new tip that a node
// stored here without its parent, and a merge that fills the walk before its last branch.
func TestAWalkThatCannotEndIsNotARewrite(t *testing.T) {
	t.Parallel()
	r := newGuardedRig(t, testserver.WithLimits(testserver.Limits{AncestorWalk: 4}))
	one := r.grow("one", "main")
	r.at("main", one)
	two := r.grow("two", "side", one)
	objs, three := commitOn("three", two)
	r.push(objs, "main", three)
	node := client.New(r.near.URL, client.StaticGrant(r.near.NodeGrant(t, "ws1", 1, repo)), client.WithBudget(0))
	if _, err := r.operator().Claim(t.Context(), "ws1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo}); err != nil {
		t.Fatal(err)
	}
	if _, err := node.PutObjects(t.Context(), []client.Object{{Type: "blob", Data: objs[0].Data}, {Type: "tree", Data: objs[1].Data}, {Type: "commit", Data: objs[2].Data}}); err != nil {
		t.Fatal(err)
	}
	if !r.holds(three) || r.holds(two) {
		t.Fatal("the test needs the new tip here and its parent only at the home")
	}
	r.set(func(w http.ResponseWriter, q *http.Request) bool {
		return q.URL.Path == "/v1/vcs/copy" && answerNothing(w, q)
	})
	_, err := r.reader().Ref(t.Context(), "main")
	failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"home": "east", "reason": "failed"})
	r.set(nil)
	r.at("main", three)

	left, leftSHA := commitOn("left")
	right, rightSHA := commitOn("right")
	wide, wideSHA := commitOn("wide", leftSHA, rightSHA)
	near, nearSHA := commitOn("near", three)
	merge, merged := commitOn("merge", wideSHA, nearSHA)
	r.push(slices.Concat(left, right, wide, near, merge), "main", merged)
	r.at("main", merged)

	far := merged
	var line []gitpack.Object
	for i := range 6 {
		add, sha := commitOn(fmt.Sprint("far", i), far)
		line, far = append(line, add...), sha
	}
	r.push(line, "main", far)
	r.refused("main", api.CodeHomeRefRewritten, "unproven", merged, far, "main")
	if err := r.operator().AcceptHomeRef(t.Context(), path, api.AcceptHomeRef{Ref: "main", From: merged, To: far}); err != nil {
		t.Fatal(err)
	}
	r.at("main", far)
}

// TestAReplicaThatAcceptsANewerTipMakesNoRewrite covers a read that gets its answer from the home just before another
// replica accepts a newer tip.
func TestAReplicaThatAcceptsANewerTipMakesNoRewrite(t *testing.T) {
	t.Parallel()
	r := newGuardedRig(t)
	one := r.grow("one", "main")
	r.at("main", one)
	two := r.grow("two", "main", one)
	objs, three := commitOn("three", two)
	raced := false
	r.set(func(w http.ResponseWriter, q *http.Request) bool {
		if raced || q.URL.Path != "/v1/vcs/refs/main" {
			return false
		}
		raced = true
		r.forward(w, q, nil)
		r.push(objs, "main", three)
		if err := testhook.Of(r.near).Meta.MoveHomeRef(q.Context(), repo, "main", one, three, nil, nil); err != nil {
			t.Error(err)
		}
		return true
	})
	if ref, err := r.reader().Ref(t.Context(), "main"); err != nil || ref.Commit != three {
		t.Errorf("main = %+v, %v, want the tip that the other replica accepted, %s", ref, err, three)
	}
	r.set(nil)
	r.at("main", three)
}

// TestAChangeOfTheGuardsHoldsForAReadThatRuns covers a branch that becomes fixed while a read waits for the home.
func TestAChangeOfTheGuardsHoldsForAReadThatRuns(t *testing.T) {
	t.Parallel()
	r := newGuardedRig(t)
	one := r.grow("one", "main")
	r.at("main", one)
	two := r.grow("two", "main", one)
	changed := false
	r.set(func(w http.ResponseWriter, q *http.Request) bool {
		if !changed {
			changed = true
			if err := r.operator().SetHomeGuards(q.Context(), path, api.HomeGuards{Fixed: []string{"main"}}); err != nil {
				t.Error(err)
			}
		}
		return false
	})
	r.refused("main", api.CodeHomeRefChanged, "fixed", one, two, "main")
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
	r := newRigOn(t, testserver.WithMeta(store))
	if _, err := r.operator().Claim(t.Context(), "ws1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo}); err != nil {
		t.Fatal(err)
	}
	node := client.New(r.near.URL, client.StaticGrant(r.near.NodeGrant(t, "ws1", 1, repo)), client.WithBudget(0))
	store.broken.Store(true)
	_, err = node.Ref(t.Context(), "main")
	failsWith(t, err, 500, api.CodeInternal, nil)
	_, err = node.Commit(t.Context(), strings.Repeat("a", 40))
	failsWith(t, err, 500, api.CodeInternal, nil)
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
	r := newRigOn(t, testserver.WithMeta(store))
	one := r.line(1, "")
	store.hook = func() {
		if _, err := r.reader().Commit(t.Context(), one); err != nil {
			t.Error(err)
		}
	}
	// The check of the grant reads the row first, and the look for the home reads it second.
	store.left.Store(2)
	if got, err := r.reader().Commit(t.Context(), one); err != nil || got.Tree == "" {
		t.Errorf("commit = %+v, %v", got, err)
	}
	if store.left.Load() > 0 {
		t.Error("the read did not look for the home")
	}
}
