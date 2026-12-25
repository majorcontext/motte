package homemoves_test

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server/hometest"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/testserver"
)

// rig adds the calls of a return.
type rig struct{ *hometest.Rig }

func newRig(t *testing.T, opts ...testserver.Option) rig {
	t.Helper()
	return rig{hometest.New(t, opts...)}
}

func newGuardedRig(t *testing.T) rig {
	t.Helper()
	return rig{hometest.NewGuarded(t)}
}

// left stores objs at near, without the ones of gone, as a client can that never sends them.
func (r rig) left(objs []gitpack.Object, gone ...gitpack.Object) {
	r.T.Helper()
	objs = slices.DeleteFunc(slices.Clone(objs), func(o gitpack.Object) bool {
		return slices.ContainsFunc(gone, func(g gitpack.Object) bool {
			return gitpack.Hash(g.Type, g.Data) == gitpack.Hash(o.Type, o.Data)
		})
	})
	r.Put(r.Node(1), objs)
}

func (r rig) returned(refs int) {
	r.T.Helper()
	want := api.HomeReturnPass{Refs: refs, Proven: refs, Complete: true}
	if got, err := r.Operator().PassHomeReturn(r.T.Context(), hometest.Path); err != nil || got != want {
		r.T.Fatalf("pass = %+v, %v, want %+v", got, err, want)
	}
}

// TestAReturnBringsWhatAHeldCommitLacks covers a commit that a client stored here without an object that it reaches. An
// earlier copy took such a commit for a whole one, and a server that opened with it would have lost the object.
func TestAReturnBringsWhatAHeldCommitLacks(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	ctx := t.Context()
	base := r.Line(3, "")
	r.returned(2)
	for i, name := range []string{"file", "tree", "commit"} {
		first, one := hometest.CommitOn("one "+name, base)
		second, two := hometest.CommitOn("two "+name, one)
		objs := slices.Concat(first, second)
		r.Push(objs, name, two)
		gone := first[i]
		r.left(objs, gone)
		lost := gitpack.Hash(gone.Type, gone.Data).String()
		if r.Holds(lost) || !r.Holds(two) {
			t.Fatalf("%s: the tip has no hole", name)
		}
		r.Set(nil)
		r.returned(i + 3)
		if !r.Holds(lost) {
			t.Errorf("%s: %s is not here after a complete pass", name, lost)
		}
		if _, haves := r.Seen(); i < 2 && (len(haves) != 1 || !slices.Contains(haves[0], base) || slices.Contains(haves[0], two)) {
			t.Errorf("%s: haves = %v, want one copy from proven commits with %s", name, haves, base)
		}
	}
	r.Set(nil)
	r.returned(5)
	if calls, _ := r.Seen(); !slices.Equal(calls, []string{"GET /v1/vcs/refs"}) {
		t.Errorf("calls of a pass with nothing left = %v, want the refs only", calls)
	}
	if ref, err := r.Reader().Ref(ctx, "file"); err != nil || ref.Home != "east" {
		t.Errorf("ref after the passes = %+v, %v, want it at its home", ref, err)
	}
}

// TestAReturnTakesManyRefs covers more names than a request may have, once in the refs of the home and once in the
// proven commits of an earlier pass.
func TestAReturnTakesManyRefs(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	const many = 4097
	objs, tip := hometest.CommitOn("many")
	root := string(objs[2].Data)
	var refs api.Refs
	for i := range many {
		c := gitpack.Object{Type: gitpack.Commit, Data: []byte(fmt.Sprint(root, i))}
		objs, refs.Refs = append(objs, c), append(refs.Refs, api.Ref{Name: fmt.Sprint("b", i), Commit: gitpack.Hash(c.Type, c.Data).String(), Generation: 1})
	}
	r.left(objs)
	r.Push(objs[:3], "topic", tip)
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		if q.URL.Path != "/v1/vcs/refs" {
			return false
		}
		_ = json.NewEncoder(w).Encode(refs)
		return true
	})
	r.returned(many)
	refs.Refs = append(refs.Refs, api.Ref{Name: "topic", Commit: tip, Generation: 1})
	r.returned(many + 1)
}

// TestAReturnNamesWhatNoServerHolds covers a commit that lacks an object at the home too: no pass may call it proven.
func TestAReturnNamesWhatNoServerHolds(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	objs, sha := hometest.CommitOn("lost", r.Line(1, ""))
	r.Push(objs[1:], "topic", sha)
	r.left(objs, objs[0])
	for range 2 {
		_, err := r.Operator().PassHomeReturn(t.Context(), hometest.Path)
		hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "bad_content", "commit": sha, "object": gitpack.Hash(gitpack.Blob, objs[0].Data).String()})
	}
}

// TestAReturnStartsNoCopyFromAnUnprovenCommit covers held commits with holes below a tip that is not here. A copy that
// takes them for whole ones never gets the holes, so each pass fails although the home has everything.
func TestAReturnStartsNoCopyFromAnUnprovenCommit(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	base := r.Line(3, "")
	var objs []gitpack.Object
	var shas []string
	for i := range 6 {
		commit, sha := hometest.CommitOn(fmt.Sprint("step ", i), append([]string{base}, shas...)[i])
		objs, shas = append(objs, commit...), append(shas, sha)
	}
	r.Push(objs, "other", shas[5])
	r.left(objs, objs[2], objs[3], objs[11], objs[17])
	r.returned(3)
	for _, o := range objs {
		if name := gitpack.Hash(o.Type, o.Data).String(); !r.Holds(name) {
			t.Errorf("%s is not here after a complete pass", name)
		}
	}
}

// TestAReturnRepairsBelowAGuardedRef covers the check of a guarded ref, which needs the new commit before the proof.
func TestAReturnRepairsBelowAGuardedRef(t *testing.T) {
	t.Parallel()
	r := newGuardedRig(t)
	base := r.Line(1, "")
	r.Push(nil, "main", base)
	r.returned(2)
	first, held := hometest.CommitOn("same", base)
	second, tip := hometest.CommitOn("same", held)
	objs := append(first, second[2])
	r.Push(objs, "main", tip)
	r.left(objs, first[1], second[2])
	r.returned(2)
	if tree := gitpack.Hash(first[1].Type, first[1].Data).String(); !r.Holds(tree) || !r.Holds(tip) {
		t.Error("a complete pass left a hole")
	}
}

// TestAReturnNamesACommitThatNobodyCanRead covers a parent that is a commit by its type only.
func TestAReturnNamesACommitThatNobodyCanRead(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	bad := gitpack.Object{Type: gitpack.Commit, Data: []byte("no tree\n")}
	parent := gitpack.Hash(bad.Type, bad.Data).String()
	objs, sha := hometest.CommitOn("child", parent)
	r.Push(append(objs, bad), "topic", sha)
	r.left(append(objs, bad))
	_, err := r.Operator().PassHomeReturn(t.Context(), hometest.Path)
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "bad_content", "commit": parent, "object": parent})
}

// TestAReturnNamesAParentThatNoServerHolds covers the answer of a home that lacks the commit itself.
func TestAReturnNamesAParentThatNoServerHolds(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	objs, sha := hometest.CommitOn("child", strings.Repeat("ab", 20))
	r.Push(objs, "topic", sha)
	r.left(objs)
	_, err := r.Operator().PassHomeReturn(t.Context(), hometest.Path)
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "bad_content", "commit": strings.Repeat("ab", 20), "object": strings.Repeat("ab", 20)})
}

func TestOnlyARepositoryWithAHomeElsewhereReturns(t *testing.T) {
	t.Parallel()
	r := rig{hometest.NewWith(t, testserver.InMemory(), api.PutRepoRequest{Name: "n", Owner: "o"})}
	_, err := r.Operator().PassHomeReturn(t.Context(), hometest.Path)
	hometest.FailsWith(t, err, 409, api.CodeHomeMoveRefused, map[string]string{"reason": string(api.MoveHomeHere)})
	_, err = r.Operator().PassHomeReturn(t.Context(), "repo_00000000000000000000000002")
	hometest.FailsWith(t, err, 404, api.CodeNotFound, nil)
}

func (r rig) homeOperator() *client.Client {
	return client.New(r.Home.URL, client.StaticGrant(r.Home.OperatorGrant(r.T)), hometest.Patient)
}

// asWest calls home with a grant that key signs.
func (r rig) asWest(key grant.Signer, scope grant.Scope) *client.Client {
	r.T.Helper()
	claims := grant.Claims{Scope: scope, Repo: hometest.Repo, Aud: r.Front, Exp: r.Now().Add(30 * time.Second).Unix()}
	if scope == grant.ScopeWrite {
		claims.OnBehalf = &grant.OnBehalf{Principal: "p"}
	}
	token, err := key.Mint(claims)
	if err != nil {
		r.T.Fatal(err)
	}
	return client.New(r.Home.URL, client.StaticGrant(token), hometest.Patient)
}

// moveAgain makes east the home again at near alone, as a second move does.
func (r rig) moveAgain() {
	r.T.Helper()
	db, ctx := testhook.Of(r.Near).Meta, r.T.Context()
	refs, err := db.Refs(ctx, hometest.Repo)
	rules, rulesErr := db.RefRules(ctx, hometest.Repo)
	row, rowErr := db.Repo(ctx, hometest.Path)
	_, moveErr := db.StartMove(ctx, hometest.Repo, "east", "", "")
	step := meta.MoveStep{Name: "again", Now: time.Now(), Until: time.Now().Add(time.Hour)}
	_, stepErr := db.TakeMove(ctx, hometest.Repo, step)
	if err := errors.Join(err, rulesErr, rowErr, moveErr, stepErr, db.HoldMove(ctx, hometest.Repo, run, time.Hour),
		db.SwitchHome(ctx, meta.HomeSwitch{Repo: hometest.Repo, Home: "east", HomeID: row.HomeID, Token: run, Step: step, Refs: refs, Rules: rules}, meta.RepoAudit(meta.HomeMoveRoute, meta.HomeMoved, hometest.Repo, "", meta.Actor{}))); err != nil {
		r.T.Error(err)
	}
}

func refusedFor(t *testing.T, err error, reason api.MoveReason) {
	t.Helper()
	hometest.FailsWith(t, err, 409, api.CodeHomeMoveRefused, map[string]string{"reason": string(reason)})
}

// TestARepositoryComesBack covers each step out of its order, the refs, the rules and the writes at each side, and a
// write that a server takes while the other one can take it too. An open that ends after a whole new move to the same
// home would put the old refs over the new ones.
func TestARepositoryComesBack(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := newGuardedRig(t)
	near, east := r.Operator(), r.homeOperator()
	base := r.Line(2, "")
	r.Push(nil, "main", base)
	if err := east.SetProtectedRefs(ctx, hometest.Repo, []string{"main", "release"}); err != nil {
		t.Fatal(err)
	}
	got, err := near.HomeReturn(ctx, hometest.Path)
	if want := (api.HomeReturn{Home: "east", Kid: r.Key.Kid, Rules: api.RefRules{Protected: []string{}, Fixed: []string{}}}); err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("return = %+v, %v, want %+v", got, err, want)
	}
	refusedFor(t, near.CloseHomeReturn(ctx, hometest.Path, run), api.MoveNotProven)
	refusedFor(t, near.OpenHomeReturn(ctx, hometest.Path), api.MoveNotClosed)
	r.returned(2)
	refusedFor(t, near.CloseHomeReturn(ctx, hometest.Path, run), api.MoveNone)
	_, err = east.StartHomeReturn(ctx, hometest.Path, "sk_none")
	refusedFor(t, err, api.MoveBadKey)
	if m, err := east.StartHomeReturn(ctx, hometest.Path, r.Key.Kid); err != nil || m.Home != "west" || m.Kid != r.Key.Kid {
		t.Fatalf("start = %+v, %v", m, err)
	}
	_, err = east.PassHomeMove(ctx, hometest.Path, api.PassHomeMove{})
	refusedFor(t, err, api.MoveOtherHome)
	refusedFor(t, near.CloseHomeReturn(ctx, hometest.Path, run), api.MoveHoldLost)
	objs, tip := hometest.CommitOn("pushed late", base)
	r.Push(objs, "topic", tip)
	if err := east.HoldHomeMove(ctx, hometest.Path, api.HoldHomeMove{Token: run, Seconds: 60}); err != nil {
		t.Fatal(err)
	}
	refusedFor(t, near.CloseHomeReturn(ctx, hometest.Path, run), api.MoveNotProven)
	r.returned(2)
	refusedFor(t, near.OpenHomeReturn(ctx, hometest.Path), api.MoveNotClosed)
	for range 2 {
		if err := near.CloseHomeReturn(ctx, hometest.Path, run); err != nil {
			t.Fatal(err)
		}
	}

	if got, err := near.HomeReturn(ctx, hometest.Path); err != nil || !got.Closed {
		t.Errorf("return after the close = %+v, %v, want it closed", got, err)
	}
	r.At("topic", tip)
	last, err := r.Reader().Ref(ctx, "topic")
	if err != nil {
		t.Fatal(err)
	}
	node := r.Node(2)
	next := r.Store(node, "next", tip)[2]
	closed := map[string]string{"reason": "closed", "home": "east"}
	_, err = node.SwapRef(ctx, "topic", last.Generation, next)
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, closed)
	_, err = node.SwapRef(ctx, "new", 0, next)
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, closed)

	late := true
	r.Set(func(_ http.ResponseWriter, q *http.Request) bool {
		if late && q.URL.Path == "/v1/vcs/home/last" {
			late = false
			if err := near.OpenHomeReturn(q.Context(), hometest.Path); err != nil {
				t.Error(err)
			}
			r.moveAgain()
		}
		return false
	})
	hometest.FailsWith(t, near.OpenHomeReturn(ctx, hometest.Path), 503, api.CodeBusy, nil)
	r.Set(nil)
	if err := near.OpenHomeReturn(ctx, hometest.Path); err != nil {
		t.Fatal(err)
	}
	refusedFor(t, near.OpenHomeReturn(ctx, hometest.Path), api.MoveHomeHere)
	refs, err := r.Reader().Refs(ctx)
	if err != nil || len(refs) != 2 || refs[0].Commit != base || refs[1].Commit != tip || refs[1].Generation <= last.Generation {
		t.Errorf("refs after the open = %+v, %v, want main at %s and topic at %s above %d", refs, err, base, tip, last.Generation)
	}
	if rules, err := near.ProtectedRefs(ctx, hometest.Repo); err != nil || !slices.Equal(rules, []string{"main", "release"}) {
		t.Errorf("protected refs after the open = %v, %v", rules, err)
	}
	if ref, err := node.SwapRef(ctx, "topic", refs[1].Generation, next); err != nil || ref.Home != "" {
		t.Errorf("a push after the open = %+v, %v", ref, err)
	}
	merge := client.New(r.Home.URL, client.StaticGrant(r.Home.MergeGrant(t, hometest.Repo)), hometest.Patient)
	if _, err := merge.SwapRef(ctx, "topic", last.Generation, base); !errors.Is(err, client.ErrHomeElsewhere) {
		t.Errorf("a write at the closed home = %v, want ErrHomeElsewhere", err)
	}
}

// TestAHomeClosesOnlyTowardsTheKeyOfItsMove covers the routes for a repository that has no home elsewhere and no move,
// a hole that stops the close, and a closed home whose key changes.
func TestAHomeClosesOnlyTowardsTheKeyOfItsMove(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := newRig(t)
	near, east := r.Operator(), r.homeOperator()
	_, err := east.HomeReturn(ctx, hometest.Path)
	refusedFor(t, err, api.MoveHomeHere)
	refusedFor(t, east.CloseHomeReturn(ctx, hometest.Path, run), api.MoveHomeHere)
	refusedFor(t, east.OpenHomeReturn(ctx, hometest.Path), api.MoveHomeHere)
	refusedFor(t, r.asWest(r.Key, grant.ScopeWrite).CloseHome(ctx, api.CloseHome{Token: run}), api.MoveNone)
	_, err = r.asWest(r.Key, grant.ScopeRead).LastHome(ctx)
	refusedFor(t, err, api.MoveNotClosed)

	other := map[string]grant.Signer{}
	for _, name := range []string{"west", "north"} {
		priv, err := signing.Generate()
		if err != nil {
			t.Fatal(err)
		}
		other[name] = grant.Signer{Kid: signing.KeyID("sk_", priv.Public()), Key: priv}
		if _, err := east.CreateKey(ctx, api.CreateKeyRequest{Principal: name, PublicKey: base64.StdEncoding.EncodeToString(priv.Public().Raw()), Class: "server", Scopes: []string{"read", "write"}, Repos: []string{hometest.Repo}}); err != nil {
			t.Fatal(err)
		}
	}
	next := other["west"].Kid
	refusedFor(t, east.RekeyHome(ctx, hometest.Path, api.RekeyHome{Kid: r.Key.Kid, Next: next}), api.MoveNotClosed)
	objs, sha := hometest.CommitOn("lost", r.Line(1, ""))
	r.Push(objs[1:], "hole", sha)
	r.left(objs, objs[0])
	if _, err := east.StartHomeReturn(ctx, hometest.Path, r.Key.Kid); err != nil {
		t.Fatal(err)
	}
	if err := east.HoldHomeMove(ctx, hometest.Path, api.HoldHomeMove{Token: run, Seconds: 60}); err != nil {
		t.Fatal(err)
	}
	refusedFor(t, r.asWest(other["north"], grant.ScopeWrite).CloseHome(ctx, api.CloseHome{Token: run}), api.MoveOtherKey)
	_, err = near.PassHomeReturn(ctx, hometest.Path)
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"commit": sha, "object": gitpack.Hash(gitpack.Blob, objs[0].Data).String()})
	hometest.FailsWith(t, near.CloseHomeReturn(ctx, hometest.Path, run), 409, api.CodeHomeMoveRefused, map[string]string{"reason": "not_proven", "ref": "hole", "want": sha})

	r.ImportTo(client.New(r.Home.URL, client.StaticGrant(r.Home.ImportGrant(t, hometest.Repo)), hometest.Patient), objs[:1])
	r.returned(3)
	if err := near.CloseHomeReturn(ctx, hometest.Path, run); err != nil {
		t.Fatal(err)
	}
	refusedFor(t, east.RekeyHome(ctx, hometest.Path, api.RekeyHome{Kid: next, Next: r.Key.Kid}), api.MoveOtherKey)
	refusedFor(t, east.RekeyHome(ctx, hometest.Path, api.RekeyHome{Kid: r.Key.Kid, Next: other["north"].Kid}), api.MoveBadKey)
	if err := east.RekeyHome(ctx, hometest.Path, api.RekeyHome{Kid: r.Key.Kid, Next: next}); err != nil {
		t.Fatal(err)
	}
	refusedFor(t, near.OpenHomeReturn(ctx, hometest.Path), api.MoveOtherKey)
	if _, err := r.asWest(r.Key, grant.ScopeRead).Refs(ctx); !errors.Is(err, client.ErrHomeElsewhere) {
		t.Errorf("the refs for the old key = %v, want ErrHomeElsewhere", err)
	}
	if last, err := r.asWest(other["west"], grant.ScopeRead).LastHome(ctx); err != nil || len(last.Refs) != 3 {
		t.Errorf("the last list for the new key = %+v, %v", last, err)
	}
}

// TestAPassGoesOnAfterACopyThatIsCut covers a home that ends its answer in the middle of a copy of a proof.
func TestAPassGoesOnAfterACopyThatIsCut(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	tip := r.Line(1500, "")
	r.Set(func(w http.ResponseWriter, q *http.Request) bool {
		if q.URL.Path != "/v1/vcs/copy" {
			return false
		}
		windows := 0
		r.Forward(w, q, func(_ int, f *api.HistoryFrame) (bool, error) {
			if windows == 1 {
				return false, errors.New("cut")
			}
			if f.Tag == api.FrameHistoryWindow {
				windows++
			}
			return true, nil
		})
		return true
	})
	_, err := r.Operator().PassHomeReturn(t.Context(), hometest.Path)
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "unreachable"})
	proven, err := testhook.Of(r.Near).Meta.ProvenCommits(t.Context(), hometest.Repo)
	if err != nil || len(proven) != 0 {
		t.Errorf("proven after the cut = %v, %v, want none", proven, err)
	}
	r.Set(nil)
	r.returned(2)
	if _, haves := r.Seen(); len(haves) < 2 || len(haves[1]) == 0 || !r.Holds(tip) {
		t.Errorf("haves of the second pass = %v, want a second copy from a commit of the first", haves)
	}
}

// TestAReadRepairsAHoleBelowAHeldCommit covers a client that stored a commit without its tree. A copy of its child began
// at that commit, so no read of the child worked, and each one stopped the copies of the whole repository.
func TestAReadRepairsAHoleBelowAHeldCommit(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	base := r.Line(3, "")
	if _, err := r.Reader().Ref(t.Context(), "topic"); err != nil {
		t.Fatal(err)
	}
	first, held := hometest.CommitOn("same", base)
	second, tip := hometest.CommitOn("same", held)
	r.Push(append(first, second[2]), "topic", tip)
	r.left(first, first[1])
	r.Set(nil)
	if ref, err := r.Reader().Ref(t.Context(), "topic"); err != nil || ref.Commit != tip {
		t.Fatalf("the child of a commit with a hole = %+v, %v, want %s", ref, err, tip)
	}
	if tree := gitpack.Hash(first[1].Type, first[1].Data).String(); !r.Holds(tree) {
		t.Error("the hole is still here")
	}
	if _, haves := r.Seen(); len(haves) < 2 || !slices.Contains(haves[len(haves)-2], base) || slices.Contains(haves[len(haves)-2], held) || !slices.Contains(haves[len(haves)-1], held) {
		t.Errorf("haves of the repair = %v, want a copy from %s and then one from %s", haves, base, held)
	}
	r.Set(nil)
	third, next := hometest.CommitOn("next", tip)
	r.Push(third, "topic", next)
	if ref, err := r.Reader().Ref(t.Context(), "topic"); err != nil || ref.Commit != next {
		t.Errorf("the next read = %+v, %v, want %s", ref, err, next)
	}
	if _, haves := r.Seen(); len(haves) != 1 {
		t.Errorf("haves of the next read = %v, want one copy", haves)
	}

	lost, hole := hometest.CommitOn("lost", next)
	child, last := hometest.CommitOn("lost", hole)
	r.Push(append(lost[1:], child[2]), "topic", last)
	r.left(lost, lost[1])
	want := map[string]string{"reason": "bad_content", "commit": last}
	_, err := r.Reader().Ref(t.Context(), "topic")
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, want)
	r.Set(nil)
	_, err = r.Reader().Ref(t.Context(), "topic")
	hometest.FailsWith(t, err, 503, api.CodeHomeUnavailable, want)
	if calls, _ := r.Seen(); !slices.Equal(calls, []string{"GET /v1/vcs/refs/topic"}) {
		t.Errorf("calls after a repair that the home cannot do = %v, want no copy", calls)
	}
}
