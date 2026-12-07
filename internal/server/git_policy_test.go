package server_test

import (
	"context"
	"strings"
	"testing"

	"github.com/majorcontext/motte/grant"
)

func TestGitPushMovesOnlyTheRefsOfAMergeGrantThatNamesRefs(t *testing.T) {
	g := newGitEnv(t)
	named := g.remote(g.path, g.Mint(t, g.Operator, grant.Claims{Scope: grant.ScopeMerge, Repo: g.text, Refs: []string{"feature/*"}}))
	w := g.clone(g.WriteGrant(t, g.text))
	g.commit(w, "w.txt", "w")
	before := g.git(w, true, "ls-remote", "origin", "refs/heads/main")
	g.git(w, true, "push", "-q", named, "HEAD:refs/heads/feature/a")
	g.git(w, true, "push", "-q", "origin", "HEAD:refs/heads/feature/w")
	g.git(w, false, "push", g.remote(g.path, mergeWithoutRefs(g.Server, g.text)), "HEAD:refs/heads/feature/c")
	if got := g.git(w, true, "ls-remote", "origin", "refs/heads/feature/c"); got != "" {
		t.Errorf("a merge grant that names no refs pushed feature/c: %q", got)
	}
	for _, args := range [][]string{{"HEAD:refs/heads/main"}, {":refs/heads/main"}, {"HEAD:refs/heads/feature/b", "HEAD:refs/heads/main"}} {
		if out := g.git(w, false, append([]string{"push", named}, args...)...); !strings.Contains(out, "not in the grant") {
			t.Errorf("push %v: %q, want a per-ref refusal that says not in the grant", args, out)
		}
	}
	if got := g.git(w, true, "ls-remote", "origin", "refs/heads/feature/b"); got == "" {
		t.Errorf("feature/b missing: a refused ref does not stop the other commands of the push")
	}
	if got := g.git(w, true, "ls-remote", "origin", "refs/heads/main"); got != before {
		t.Errorf("main = %q, want %q: a ref that the grant does not name never moves", got, before)
	}
}

func TestGitPushHonorsProtectedRefsAndRecordsEvents(t *testing.T) {
	g := newGitEnv(t)
	ctx := context.Background()
	op := g.Client(g.operator())
	if err := op.SetProtectedRefs(ctx, g.text, []string{"main", "release/*"}); err != nil {
		t.Fatal(err)
	}
	write, merge := g.WriteGrant(t, g.text), g.remote(g.path, g.MergeGrant(t, g.text))
	w := g.clone(write)
	g.commit(w, "w.txt", "w")
	for _, dst := range []string{"main", "release/1"} {
		if out := g.git(w, false, "push", "origin", "HEAD:refs/heads/"+dst); !strings.Contains(out, "protected") {
			t.Errorf("write push to %s: %q, want a per-ref refusal that says protected", dst, out)
		}
	}
	g.git(w, true, "push", "-q", "origin", "HEAD:refs/heads/feature")
	g.git(w, false, "push", "origin", ":refs/heads/main")
	g.git(w, true, "push", "-q", merge, "HEAD:refs/heads/main")
	g.git(w, true, "push", "-q", merge, "HEAD:refs/heads/release/1")
	if out := g.git(w, false, "push", merge, ":release/1"); !strings.Contains(out, "non-fast-forward") {
		t.Errorf("merge delete of a numbered ref: %q, want a per-ref refusal that says non-fast-forward", out)
	}
	if got, head := g.git(w, true, "ls-remote", "origin", "refs/heads/main"), g.head(w); !strings.HasPrefix(got, head) {
		t.Errorf("main after the merge push = %q, want %s", got, head)
	}

	evs, _, err := op.Events(ctx, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string][]string{}
	for _, e := range evs {
		kinds[e.Ref] = append(kinds[e.Ref], e.Kind)
	}
	want := map[string]string{"main": "[operator merge]", "feature": "[write]", "release/1": "[merge]"}
	for ref, w := range want {
		if got := strings.Join(kinds[ref], " "); "["+got+"]" != w {
			t.Errorf("events of %s = %s, want %s: every accepted push has one, a refused push none", ref, kinds[ref], w)
		}
	}
	if len(evs) != 4 {
		t.Errorf("events = %+v, want 4", evs)
	}
}

func TestGitPushToANumberedRefRefusesARewriteAndAMerge(t *testing.T) {
	g := newGitEnv(t)
	if err := g.Client(g.operator()).SetProtectedRefs(context.Background(), g.text, []string{"main"}); err != nil {
		t.Fatal(err)
	}
	merge := g.remote(g.path, g.MergeGrant(t, g.text))
	w := g.clone(g.WriteGrant(t, g.text))
	g.commit(w, "a.txt", "a")
	g.git(w, true, "push", "-q", merge, "HEAD:refs/heads/main")
	pushed := g.head(w)
	g.git(w, true, "reset", "-q", "--hard", "HEAD~1")
	g.commit(w, "b.txt", "b")
	if out := g.git(w, false, "push", "--force", merge, "HEAD:refs/heads/main"); !strings.Contains(out, "non-fast-forward") {
		t.Errorf("a rewrite of a numbered ref: %q, want a per-ref refusal that says non-fast-forward", out)
	}
	g.git(w, true, "merge", "-q", "--no-ff", "-m", "m", pushed)
	if out := g.git(w, false, "push", merge, "HEAD:refs/heads/main"); !strings.Contains(out, "non-fast-forward") {
		t.Errorf("a merge commit on a numbered ref: %q, want a per-ref refusal that says non-fast-forward", out)
	}
	if got := g.git(w, true, "ls-remote", "origin", "refs/heads/main"); !strings.HasPrefix(got, pushed) {
		t.Errorf("main = %q, want it unmoved at %s", got, pushed)
	}
}
