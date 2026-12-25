package main

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
)

var homeRules = meta.RefRules{Protected: []string{"main"}, Fixed: []string{"v<*"}}

// away makes a repository of near with its home at east, which has the refs main and topic and homeRules.
func (r moveRig) away(n int) string {
	r.t.Helper()
	ctx, path := r.t.Context(), fmt.Sprintf("repo_%026d", 1000+n)
	repo, home := "native:"+path, testhook.Of(r.home).Meta
	r.mu.Lock()
	r.repos = append(r.repos, repo)
	err := r.admin(r.home).SetKeyRepos(ctx, r.key.Kid, r.repos)
	r.mu.Unlock()
	for _, do := range []func() error{
		func() error { return r.admin(r.home).PutRepo(ctx, path, api.PutRepoRequest{Name: "n", Owner: "o"}) },
		func() error {
			main, err := home.Ref(ctx, repo, "main")
			if err == nil {
				_, err = home.MergeRef(ctx, repo, "topic", 0, main.Commit)
			}
			return err
		},
		func() error {
			return home.SetProtectedRefs(ctx, repo, homeRules.Protected, time.Now().Add(time.Hour))
		},
		func() error { return r.admin(r.home).SetFixedRefs(ctx, repo, homeRules.Fixed) },
		func() error {
			return r.admin(r.near).PutRepo(ctx, path, api.PutRepoRequest{Name: "n", Owner: "o", Home: "east", Guards: &api.HomeGuards{Forward: []string{"main"}, Fixed: []string{}}})
		},
	} {
		if err == nil {
			err = do()
		}
	}
	if err != nil {
		r.t.Fatal(err)
	}
	return path
}

// here requires that near is the home and has the refs and the rules of the old one.
func (r moveRig) here(path string, refs int, rules meta.RefRules) {
	r.t.Helper()
	ctx, repo, near := r.t.Context(), "native:"+path, testhook.Of(r.near).Meta
	if at, err := r.admin(r.near).Repo(ctx, path); err != nil || at.Home != "" {
		r.t.Errorf("%s = %+v, %v, want the home here", path, at, err)
	}
	if got, err := near.Refs(ctx, repo); err != nil || len(got) != refs {
		r.t.Errorf("%s has %+v, %v, want %d refs", path, got, err, refs)
	}
	if got, err := near.RefRules(ctx, repo); err != nil || !reflect.DeepEqual(got, rules) {
		r.t.Errorf("%s has the rules %+v, %v, want %+v", path, got, err, rules)
	}
}

// TestRepoComesBackAfterAStopAtEachCall cuts each call of a run that takes a repository back, before it arrives and
// after. A run that stops after the close without the command that goes on leaves a repository that nobody can write.
func TestRepoComesBackAfterAStopAtEachCall(t *testing.T) {
	t.Parallel()
	r := newMoveRig(t)
	path := r.away(0)
	code, out, calls := r.record(&moveRun{token: moveToken, back: true}, path)
	for _, want := range []string{`the ref rules of east win: protected ["main"], fixed ["v<*"]. This server had protected [], fixed []`, "now east closes", "NOBODY CAN WRITE", "opened: ", "2 refs, each as in the open"} {
		if code != 0 || !strings.Contains(out, want) {
			t.Fatalf("back: exit %d, %s, want %q", code, out, want)
		}
	}
	r.here(path, 2, homeRules)
	if code, out, _ := r.record(&moveRun{token: moveToken, back: true}, path); code != 0 || !strings.Contains(out, "is this server already") {
		t.Errorf("a repository that is back: exit %d, %s", code, out)
	}
	for n := range calls {
		for _, arrives := range []bool{false, true} {
			if arrives && strings.HasPrefix(calls[n], "GET ") {
				continue
			}
			t.Run(fmt.Sprintf("%d %s arrives %t", n, calls[n], arrives), func(t *testing.T) {
				t.Parallel()
				r := moveRig{t, r.moveServers}
				path := r.away(2*n + 1 + map[bool]int{true: 1}[arrives])
				_, out, _ := r.record(&moveRun{token: moveToken, back: true, cut: func(at int) (bool, bool) { return at == n, arrives }}, path)
				closed := testhook.Of(r.home).Meta
				_ = closed.HoldMove(t.Context(), "native:"+path, moveToken, 0)
				if at, err := r.admin(r.home).Repo(t.Context(), path); err != nil || at.Home != "" && !strings.Contains(out, "motte repo move --back --no-rollback --key ") {
					t.Errorf("a closed home without the command that goes on: %+v, %v, %s", at, err, out)
				}
				if code, out, _ := r.record(&moveRun{token: moveToken, back: true}, path); code != 0 {
					t.Errorf("the run after a stop at call %d, %s, arrived %t: exit %d, %s", n, calls[n], arrives, code, out)
				}
				r.here(path, 2, homeRules)
			})
		}
	}
	t.Run("there and back", func(t *testing.T) {
		t.Parallel()
		moveRig{t, r.moveServers}.thereAndBack(t)
	})
	t.Run("rekey", func(t *testing.T) {
		t.Parallel()
		r.rekeyAsksFirst(t)
	})
}

// thereAndBack moves a repository to east, writes it there in and before the way back, and finds a home that another
// call closed before near had what its refs reach.
func (r moveRig) thereAndBack(t *testing.T) {
	path := r.repo(500)
	repo, home := "native:"+path, testhook.Of(r.home).Meta
	if code, out := r.run(nil, path); code != 0 || !strings.Contains(out, `ref rules of the home: protected ["main" "topic"], fixed ["refs/tags/*"]`) {
		t.Fatalf("there: exit %d, %s", code, out)
	}
	write := func(ref string) {
		main, err := home.Ref(t.Context(), repo, "main")
		if err == nil {
			_, err = home.MergeRef(t.Context(), repo, ref, 0, main.Commit)
		}
		if err != nil {
			t.Error(err)
		}
	}
	write("before")
	late := func(_ int, call string) {
		if call == "PUT home hold" {
			if _, err := home.Ref(t.Context(), repo, "late"); err != nil {
				write("late")
			}
		}
	}
	if code, out, _ := r.record(&moveRun{token: moveToken, back: true, before: late}, path); code != 0 || strings.Contains(out, " win: ") {
		t.Errorf("back: exit %d, %s", code, out)
	}
	r.here(path, 4, meta.RefRules{Protected: []string{"main", "topic"}, Fixed: []string{"refs/tags/*"}})

	path = r.away(501)
	repo = "native:" + path
	east := r.admin(r.home)
	if _, err := east.StartHomeReturn(t.Context(), path, r.key.Kid); err != nil {
		t.Fatal(err)
	}
	if err := east.HoldHomeMove(t.Context(), path, api.HoldHomeMove{Token: otherToken, Seconds: 60}); err != nil {
		t.Fatal(err)
	}
	refs, err := r.home.Client(r.home.ReadGrant(t, repo), client.WithBudget(0)).Refs(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	r.closeAsNear(repo, api.CloseHome{Token: otherToken, Refs: refs})
	if code, out, _ := r.record(&moveRun{token: moveToken, back: true}, path); code != 0 || !strings.Contains(out, "2 proven, complete true") {
		t.Errorf("a home that closed before the proof: exit %d, %s", code, out)
	}
	r.here(path, 2, homeRules)
}

// closeAsNear closes the home with the key of near, which near itself does only with refs that it proved.
func (r moveRig) closeAsNear(repo string, c api.CloseHome) {
	r.t.Helper()
	cl := client.New(r.east, func(context.Context) (string, error) {
		return r.key.Mint(grant.Claims{Scope: grant.ScopeWrite, Repo: repo, Aud: r.east, OnBehalf: &grant.OnBehalf{Principal: "p"}, Exp: time.Now().Add(grant.MaxLife(grant.ScopeWrite)).Unix()})
	}, client.WithBudget(0))
	if err := cl.CloseHome(r.t.Context(), c); err != nil {
		r.t.Fatal(err)
	}
}

// rekeyAsksFirst covers the one command that can make two homes.
func (r moveRig) rekeyAsksFirst(t *testing.T) {
	r.t = t
	path := r.away(502)
	env := map[string]string{"MOTTE_URL": r.home.URL, "MOTTE_TOKEN": r.home.OperatorGrant(t)}
	for _, c := range []struct {
		args []string
		code int
		out  string
	}{
		{[]string{"--from", "a", path}, 2, "usage"},
		{[]string{"--from", "a", "--to", r.key.Kid, path}, 2, "DANGER"},
		{[]string{"--from", "a", "--to", r.key.Kid, "--not-opened", path}, 1, "is not closed"},
	} {
		var out bytes.Buffer
		if code := runRepo(t.Context(), append([]string{"rekey"}, c.args...), func(k string) string { return env[k] }, &out, &out); code != c.code || !strings.Contains(out.String(), c.out) {
			t.Errorf("rekey %v: exit %d, %s, want %d and %q", c.args, code, out.String(), c.code, c.out)
		}
	}
}

func TestMoveAgainIsACommandForAShell(t *testing.T) {
	t.Parallel()
	env := map[string]string{"MOTTE_URL": "https://here.example", "MOTTE_HEADERS_FILE": "it's here"}
	got := moveAgain([]string{"--back", "--key", "a b", "repo"}, func(k string) string { return env[k] })
	if want := `MOTTE_URL=https://here.example MOTTE_HEADERS_FILE='it'\''s here' motte repo move --back --key 'a b' repo`; got != want {
		t.Errorf("again = %s, want %s", got, want)
	}
}
