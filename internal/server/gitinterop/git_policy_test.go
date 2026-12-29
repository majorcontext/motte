package gitinterop

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/server/servertest"
)

func TestGitPushMovesOnlyTheRefsOfAMergeGrantThatNamesRefs(t *testing.T) {
	t.Parallel()
	g := servertest.NewGitEnv(t)
	named := g.Remote(g.Path, g.Mint(t, g.Operator, grant.Claims{Scope: grant.ScopeMerge, Repo: g.Text, Refs: []string{"feature/*"}}))
	w := g.Clone(g.WriteGrant(t, g.Text))
	g.Commit(w, "w.txt", "w")
	before := g.Git(w, true, "ls-remote", "origin", "refs/heads/main")
	g.Git(w, true, "push", "-q", named, "HEAD:refs/heads/feature/a")
	g.Git(w, true, "push", "-q", "origin", "HEAD:refs/heads/feature/w")
	g.Git(w, false, "push", g.Remote(g.Path, servertest.MergeWithoutRefs(g.Server, g.Text)), "HEAD:refs/heads/feature/c")
	if got := g.Git(w, true, "ls-remote", "origin", "refs/heads/feature/c"); got != "" {
		t.Errorf("a merge grant that names no refs pushed feature/c: %q", got)
	}
	for _, args := range [][]string{{"HEAD:refs/heads/main"}, {":refs/heads/main"}, {"HEAD:refs/heads/feature/b", "HEAD:refs/heads/main"}} {
		if out := g.Git(w, false, append([]string{"push", named}, args...)...); !strings.Contains(out, "not in the grant") {
			t.Errorf("push %v: %q, want a per-ref refusal that says not in the grant", args, out)
		}
	}
	if got := g.Git(w, true, "ls-remote", "origin", "refs/heads/feature/b"); got == "" {
		t.Errorf("feature/b missing: a refused ref does not stop the other commands of the push")
	}
	if got := g.Git(w, true, "ls-remote", "origin", "refs/heads/main"); got != before {
		t.Errorf("main = %q, want %q: a ref that the grant does not name never moves", got, before)
	}
}

func TestGitPushHonorsProtectedRefsAndRecordsEvents(t *testing.T) {
	t.Parallel()
	g := servertest.NewGitEnv(t)
	ctx := context.Background()
	op := g.Client(g.OperatorToken())
	if err := op.SetProtectedRefs(ctx, g.Text, []string{"main", "release/*"}); err != nil {
		t.Fatal(err)
	}
	write, merge := g.WriteGrant(t, g.Text), g.Remote(g.Path, g.MergeGrant(t, g.Text))
	w := g.Clone(write)
	g.Commit(w, "w.txt", "w")
	for _, dst := range []string{"main", "release/1"} {
		if out := g.Git(w, false, "push", "origin", "HEAD:refs/heads/"+dst); !strings.Contains(out, "protected") {
			t.Errorf("write push to %s: %q, want a per-ref refusal that says protected", dst, out)
		}
	}
	g.Git(w, true, "push", "-q", "origin", "HEAD:refs/heads/feature")
	g.Git(w, false, "push", "origin", ":refs/heads/main")
	g.Git(w, true, "push", "-q", merge, "HEAD:refs/heads/main")
	g.Git(w, true, "push", "-q", merge, "HEAD:refs/heads/release/1")
	if out := g.Git(w, false, "push", merge, ":release/1"); !strings.Contains(out, "non-fast-forward") {
		t.Errorf("merge delete of a numbered ref: %q, want a per-ref refusal that says non-fast-forward", out)
	}
	if got, head := g.Git(w, true, "ls-remote", "origin", "refs/heads/main"), g.Head(w); !strings.HasPrefix(got, head) {
		t.Errorf("main after the merge push = %q, want %s", got, head)
	}

	if err := op.SetFixedRefs(ctx, g.Text, []string{"refs/tags/*"}); err != nil {
		t.Fatal(err)
	}
	g.Git(w, true, "push", "-q", merge, "HEAD:refs/tags/v1")
	for _, spec := range []string{"+HEAD~1:refs/tags/v1", ":refs/tags/v1"} {
		if out := g.Git(w, false, "push", merge, spec); !strings.Contains(out, "(fixed)") {
			t.Errorf("push of %s to a fixed ref: %q, want a per-ref refusal that says fixed", spec, out)
		}
	}

	evs, _, err := op.Events(ctx, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string][]string{}
	for _, e := range evs {
		kinds[e.Ref] = append(kinds[e.Ref], e.Kind)
	}
	want := map[string]string{"main": "[operator merge]", "feature": "[write]", "release/1": "[merge]", "refs/tags/v1": "[merge]"}
	for ref, w := range want {
		if got := strings.Join(kinds[ref], " "); "["+got+"]" != w {
			t.Errorf("events of %s = %s, want %s: every accepted push has one, a refused push none", ref, kinds[ref], w)
		}
	}
	if len(evs) != 5 {
		t.Errorf("events = %+v, want 5", evs)
	}
}

func TestGitPushToANumberedRefRefusesARewriteAndAMerge(t *testing.T) {
	t.Parallel()
	g := servertest.NewGitEnv(t)
	if err := g.Client(g.OperatorToken()).SetProtectedRefs(context.Background(), g.Text, []string{"main"}); err != nil {
		t.Fatal(err)
	}
	merge := g.Remote(g.Path, g.MergeGrant(t, g.Text))
	w := g.Clone(g.WriteGrant(t, g.Text))
	g.Commit(w, "a.txt", "a")
	g.Git(w, true, "push", "-q", merge, "HEAD:refs/heads/main")
	pushed := g.Head(w)
	g.Git(w, true, "reset", "-q", "--hard", "HEAD~1")
	g.Commit(w, "b.txt", "b")
	if out := g.Git(w, false, "push", "--force", merge, "HEAD:refs/heads/main"); !strings.Contains(out, "non-fast-forward") {
		t.Errorf("a rewrite of a numbered ref: %q, want a per-ref refusal that says non-fast-forward", out)
	}
	tree, _, _ := strings.Cut(g.Git(w, true, "cat-file", "commit", pushed), "\n")
	raw := tree + "\nparent " + pushed + "\nauthor a <a@example.com> 1 +0000\ncommitter a <a@example.com> 1 +0000\njj:trees " +
		strings.Repeat("1", 40) + " " + strings.Repeat("2", 40) + " " + strings.Repeat("3", 40) + "\n\nopen\n"
	if err := os.WriteFile(filepath.Join(w, "raw"), []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	open := g.Git(w, true, "hash-object", "-t", "commit", "-w", "raw")
	if out := g.Git(w, false, "push", merge, open+":refs/heads/main"); !strings.Contains(out, "has a conflict that is not resolved") {
		t.Errorf("a commit with a conflict on a numbered ref: %q, want a per-ref refusal that says so", out)
	}
	g.Git(w, true, "merge", "-q", "--no-ff", "-m", "m", pushed)
	if out := g.Git(w, false, "push", merge, "HEAD:refs/heads/main"); !strings.Contains(out, "non-fast-forward") {
		t.Errorf("a merge commit on a numbered ref: %q, want a per-ref refusal that says non-fast-forward", out)
	}
	if got := g.Git(w, true, "ls-remote", "origin", "refs/heads/main"); !strings.HasPrefix(got, pushed) {
		t.Errorf("main = %q, want it unmoved at %s", got, pushed)
	}
}
