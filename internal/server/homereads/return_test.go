package homereads_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/testserver"
)

// left stores objs at near, without the ones of gone, as a client can that never sends them.
func (r *rig) left(objs []gitpack.Object, gone ...gitpack.Object) {
	r.t.Helper()
	objs = slices.DeleteFunc(slices.Clone(objs), func(o gitpack.Object) bool {
		return slices.ContainsFunc(gone, func(g gitpack.Object) bool {
			return gitpack.Hash(g.Type, g.Data) == gitpack.Hash(o.Type, o.Data)
		})
	})
	r.put(r.node(1), objs)
}

func (r *rig) returned(refs int) {
	r.t.Helper()
	want := api.HomeReturnPass{Refs: refs, Proven: refs, Complete: true}
	if got, err := r.operator().PassHomeReturn(r.t.Context(), path); err != nil || got != want {
		r.t.Fatalf("pass = %+v, %v, want %+v", got, err, want)
	}
}

// TestAReturnBringsWhatAHeldCommitLacks covers a commit that a client stored here without an object that it reaches. An
// earlier copy took such a commit for a whole one, and a server that opened with it would have lost the object.
func TestAReturnBringsWhatAHeldCommitLacks(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	ctx := t.Context()
	base := r.line(3, "")
	r.returned(2)
	for i, name := range []string{"file", "tree", "commit"} {
		first, one := commitOn("one "+name, base)
		second, two := commitOn("two "+name, one)
		objs := slices.Concat(first, second)
		r.push(objs, name, two)
		gone := first[i]
		r.left(objs, gone)
		lost := gitpack.Hash(gone.Type, gone.Data).String()
		if r.holds(lost) || !r.holds(two) {
			t.Fatalf("%s: the tip has no hole", name)
		}
		r.set(nil)
		r.returned(i + 3)
		if !r.holds(lost) {
			t.Errorf("%s: %s is not here after a complete pass", name, lost)
		}
		if _, haves := r.seen(); i < 2 && (len(haves) != 1 || !slices.Contains(haves[0], base) || slices.Contains(haves[0], two)) {
			t.Errorf("%s: haves = %v, want one copy from proven commits with %s", name, haves, base)
		}
	}
	r.set(nil)
	r.returned(5)
	if calls, _ := r.seen(); !slices.Equal(calls, []string{"GET /v1/vcs/refs"}) {
		t.Errorf("calls of a pass with nothing left = %v, want the refs only", calls)
	}
	if ref, err := r.reader().Ref(ctx, "file"); err != nil || ref.Home != "east" {
		t.Errorf("ref after the passes = %+v, %v, want it at its home", ref, err)
	}
}

// TestAReturnNamesWhatNoServerHolds covers a commit that lacks an object at the home too: no pass may call it proven.
func TestAReturnNamesWhatNoServerHolds(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	objs, sha := commitOn("lost", r.line(1, ""))
	r.push(objs[1:], "topic", sha)
	r.left(objs, objs[0])
	for range 2 {
		_, err := r.operator().PassHomeReturn(t.Context(), path)
		failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "bad_content", "commit": sha, "object": gitpack.Hash(gitpack.Blob, objs[0].Data).String()})
	}
}

// TestAReturnStartsNoCopyFromAnUnprovenCommit covers held commits with holes below a tip that is not here. A copy that
// takes them for whole ones never gets the holes, so each pass fails although the home has everything.
func TestAReturnStartsNoCopyFromAnUnprovenCommit(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	base := r.line(3, "")
	var objs []gitpack.Object
	var shas []string
	for i := range 6 {
		commit, sha := commitOn(fmt.Sprint("step ", i), append([]string{base}, shas...)[i])
		objs, shas = append(objs, commit...), append(shas, sha)
	}
	r.push(objs, "other", shas[5])
	r.left(objs, objs[2], objs[3], objs[11], objs[17])
	r.returned(3)
	for _, o := range objs {
		if name := gitpack.Hash(o.Type, o.Data).String(); !r.holds(name) {
			t.Errorf("%s is not here after a complete pass", name)
		}
	}
}

// TestAReturnRepairsBelowAGuardedRef covers the check of a guarded ref, which needs the new commit before the proof.
func TestAReturnRepairsBelowAGuardedRef(t *testing.T) {
	t.Parallel()
	r := newGuardedRig(t)
	base := r.line(1, "")
	r.push(nil, "main", base)
	r.returned(2)
	first, held := commitOn("same", base)
	second, tip := commitOn("same", held)
	objs := append(first, second[2])
	r.push(objs, "main", tip)
	r.left(objs, first[1], second[2])
	r.returned(2)
	if tree := gitpack.Hash(first[1].Type, first[1].Data).String(); !r.holds(tree) || !r.holds(tip) {
		t.Error("a complete pass left a hole")
	}
}

// TestAReturnNamesACommitThatNobodyCanRead covers a parent that is a commit by its type only.
func TestAReturnNamesACommitThatNobodyCanRead(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	bad := gitpack.Object{Type: gitpack.Commit, Data: []byte("no tree\n")}
	parent := gitpack.Hash(bad.Type, bad.Data).String()
	objs, sha := commitOn("child", parent)
	r.push(append(objs, bad), "topic", sha)
	r.left(append(objs, bad))
	_, err := r.operator().PassHomeReturn(t.Context(), path)
	failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "bad_content", "commit": parent, "object": parent})
}

// TestAReturnNamesAParentThatNoServerHolds covers the answer of a home that lacks the commit itself.
func TestAReturnNamesAParentThatNoServerHolds(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	objs, sha := commitOn("child", strings.Repeat("ab", 20))
	r.push(objs, "topic", sha)
	r.left(objs)
	_, err := r.operator().PassHomeReturn(t.Context(), path)
	failsWith(t, err, 503, api.CodeHomeUnavailable, map[string]string{"reason": "bad_content", "commit": strings.Repeat("ab", 20), "object": strings.Repeat("ab", 20)})
}

func TestOnlyARepositoryWithAHomeElsewhereReturns(t *testing.T) {
	t.Parallel()
	r := newRigWith(t, testserver.InMemory(), api.PutRepoRequest{Name: "n", Owner: "o"})
	_, err := r.operator().PassHomeReturn(t.Context(), path)
	failsWith(t, err, 409, api.CodeHomeMoveRefused, map[string]string{"reason": string(api.MoveHomeHere)})
	_, err = r.operator().PassHomeReturn(t.Context(), "repo_00000000000000000000000002")
	failsWith(t, err, 404, api.CodeNotFound, nil)
}
