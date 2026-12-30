package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/quartz"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity/devicekey"
	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/testserver"
	"go.majorcontext.com/tools/testcount"
)

const (
	moveToken  = "run_0000000000000001"
	otherToken = "run_0000000000000002"
)

// moveRig is a server and the home that it knows as east. The command reaches both through front, which can cut a call.
type moveRig struct {
	t *testing.T
	*moveServers
}

type moveServers struct {
	near, home *testserver.Server
	env        map[string]string
	flags      []string
	key        grant.Signer
	east       string
	repos      []string
	front      string
	mu         sync.Mutex
	runs       []*moveRun
	// dropOpen makes the home open a closed copy and give no answer.
	dropOpen atomic.Bool
}

// moveRun is one run of the command. cut says whether the command gets no answer to its call n, and whether the
// call arrives. before runs before a call goes on. held is the start of the hold, or zero without one.
type moveRun struct {
	token  string
	calls  []string
	cut    func(n int) (cut, arrives bool)
	before func(n int, call string)
	held   time.Time
	// back is a run with --back and without --to.
	back bool
	// state is a run of `motte repo state`.
	state bool
	// answer answers a cut call in place of the server.
	answer http.HandlerFunc
	// clk is the clock of the run, and nil for the real one. inside runs in the home while it reads the body of a call.
	clk    clock.Clock
	inside func(call string)
	// open counts the calls that the servers still run, also after the command gave up on them.
	open sync.WaitGroup
}

func newMoveRig(t *testing.T) moveRig {
	t.Helper()
	r := moveRig{t, &moveServers{}}
	pair, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	r.key = grant.Signer{Kid: signing.KeyID("sk_", pair.Public()), Key: pair}
	serve := func(h http.HandlerFunc) string {
		testcount.Add(t, testcount.Servers)
		s := httptest.NewServer(h)
		t.Cleanup(s.Close)
		return s.URL
	}
	pass := func(to **testserver.Server) http.HandlerFunc {
		return func(w http.ResponseWriter, q *http.Request) { testhook.Of(*to).Handler.ServeHTTP(w, q) }
	}
	r.east = serve(func(w http.ResponseWriter, q *http.Request) {
		if !r.dropOpen.Load() || !strings.HasSuffix(q.URL.Path, "/home/open") {
			pass(&r.home)(w, q)
			return
		}
		pass(&r.home)(httptest.NewRecorder(), q)
		panic(http.ErrAbortHandler)
	})
	east := r.east
	v := &devicekey.Verifier{Now: time.Now}
	r.home = testserver.Start(t, testserver.InMemory(), testserver.WithAudience(east), testserver.WithDeviceKeys(v))
	v.Keys = testhook.Of(r.home).Meta
	r.near = testserver.Start(t, testserver.InMemory(), testserver.WithHistory(), testserver.WithHomeAt("east", east, r.key))
	r.repos = []string{"native:none"}
	if _, err := r.admin(r.home).CreateKey(t.Context(), api.CreateKeyRequest{Principal: "west", PublicKey: base64.StdEncoding.EncodeToString(pair.Public().Raw()), Class: "server", Scopes: []string{"read", "write"}, Repos: r.repos}); err != nil {
		t.Fatal(err)
	}
	r.front = serve(func(w http.ResponseWriter, q *http.Request) {
		part := strings.SplitN(q.URL.Path, "/", 4)
		id, _ := strconv.Atoi(part[1])
		side, to := part[2], map[string]**testserver.Server{"near": &r.near, "home": &r.home}[part[2]]
		if !slices.Equal(q.Header.Values("X-Secret"), []string{side}) {
			t.Errorf("%s has the secrets %q", q.URL.Path, q.Header.Values("X-Secret"))
		}
		r.mu.Lock()
		run, cut, arrives := r.runs[id], false, false
		run.open.Add(1)
		defer run.open.Done()
		run.calls = append(run.calls, q.Method+" "+side+" "+part[3][strings.LastIndex(part[3], "/")+1:])
		if run.cut != nil {
			cut, arrives = run.cut(len(run.calls) - 1)
		}
		n, call := len(run.calls)-1, run.calls[len(run.calls)-1]
		if call == "PUT near hold" {
			if run.held.IsZero() {
				run.held = time.Now()
			} else {
				run.held = time.Time{}
			}
		}
		if call == "PUT home protected-refs" || call == "PUT home fixed-refs" {
			if end := grantEnd(q); end.After(run.held.Add(30 * time.Second)) {
				t.Errorf("%s has a grant until %v, and the hold is from %v", call, end, run.held)
			}
		}
		r.mu.Unlock()
		if run.before != nil {
			run.before(n, call)
		}
		next := http.StripPrefix("/"+part[1]+"/"+side, pass(to))
		if run.inside != nil && q.Method == http.MethodPut {
			q.Body = &lateBody{ReadCloser: q.Body, wait: sync.OnceFunc(func() { run.inside(call) })}
		}
		if !cut {
			next.ServeHTTP(w, q)
			return
		}
		if arrives {
			next.ServeHTTP(httptest.NewRecorder(), q)
		}
		if run.answer != nil {
			run.answer(w, q)
			return
		}
		w.WriteHeader(http.StatusBadGateway)
	})
	r.env = map[string]string{"MOTTE_HEADERS_FILE": file(t, "X-Secret: near\n"), "MOTTE_HOME_HEADERS_FILE": file(t, "X-Secret: home\n")}
	r.flags = []string{"--to", "east", "--no-rollback",
		"--key", keyFile(t, r.near.Operator), "--kid", r.near.Operator.Kid, "--home-key", keyFile(t, r.home.Operator), "--home-kid", r.home.Operator.Kid}
	return r
}

// lateBody runs wait before the first read, which is after the server accepted the grant of the request.
type lateBody struct {
	io.ReadCloser
	wait func()
}

func (b *lateBody) Read(p []byte) (int, error) {
	b.wait()
	return b.ReadCloser.Read(p)
}

func grantEnd(q *http.Request) time.Time {
	var c grant.Claims
	parts := strings.Split(q.Header.Get("Authorization"), ".")
	if raw, err := base64.RawURLEncoding.DecodeString(parts[1]); err == nil {
		_ = json.Unmarshal(raw, &c)
	}
	return time.Unix(c.Exp, 0)
}

func keyFile(t *testing.T, s grant.Signer) string {
	t.Helper()
	pem, err := s.Key.(*signing.Private).PEM()
	if err != nil {
		t.Fatal(err)
	}
	return file(t, string(pem))
}

func file(t *testing.T, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func (r moveRig) admin(s *testserver.Server) *client.Client {
	return s.Client(s.OperatorGrant(r.t), client.WithBudget(0))
}

// repo creates a repository with a branch, a tag and rules at near, and lets near use it at the home.
func (r moveRig) repo(n int) string {
	r.t.Helper()
	ctx, path := r.t.Context(), fmt.Sprintf("repo_%026d", n)
	repo := "native:" + path
	near := testhook.Of(r.near).Meta
	r.mu.Lock()
	r.repos = append(r.repos, repo)
	err := r.admin(r.home).SetKeyRepos(ctx, r.key.Kid, r.repos)
	r.mu.Unlock()
	for _, do := range []func() error{
		func() error { return r.admin(r.near).PutRepo(ctx, path, api.PutRepoRequest{Name: "n", Owner: "o"}) },
		func() error { r.write(repo, "topic"); return nil },
		func() error {
			return near.SetProtectedRefs(ctx, repo, []string{"main", "topic"}, time.Now().Add(time.Hour))
		},
		func() error { return r.admin(r.near).SetFixedRefs(ctx, repo, []string{"refs/tags/*"}) },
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

// write makes a ref at near, at the commit of main.
func (r moveRig) write(repo, ref string) {
	r.t.Helper()
	near := testhook.Of(r.near).Meta
	main, err := near.Ref(r.t.Context(), repo, "main")
	if err == nil {
		_, err = near.MergeRef(r.t.Context(), repo, ref, 0, main.Commit)
	}
	if err != nil {
		r.t.Fatal(err)
	}
}

func (r moveRig) run(cut func(n int) (bool, bool), args ...string) (int, string) {
	r.t.Helper()
	code, out, _ := r.record(&moveRun{token: moveToken, cut: cut}, args...)
	return code, out
}

// record is run that returns the calls of the command too.
func (r moveRig) record(run *moveRun, args ...string) (int, string, []string) {
	r.t.Helper()
	r.mu.Lock()
	at := fmt.Sprintf("%s/%d/", r.front, len(r.runs))
	r.runs = append(r.runs, run)
	r.mu.Unlock()
	env := maps.Clone(r.env)
	env["MOTTE_URL"] = at + "near"
	var out bytes.Buffer
	flags := r.flags
	if run.back {
		flags = append([]string{"--back"}, r.flags[2:]...)
	}
	if run.state {
		flags = r.flags[3:]
	}
	args, get := slices.Concat(flags, []string{"--home-url", at + "home"}, args), func(k string) string { return env[k] }
	var code int
	if run.state {
		code = runRepoState(r.t.Context(), args, get, &out, &out, clock.Or(run.clk))
	} else {
		code = runRepoMove(r.t.Context(), args, get, &out, &out, clock.Or(run.clk), run.token)
	}
	run.open.Wait()
	return code, out.String(), run.calls
}

// sameAsBefore is true for a stop at a read: a write that is cut arrives, so both servers are as after the stop at the
// call before, and the run that goes on from there is the same.
func sameAsBefore(calls []string, n int) bool { return n > 0 && strings.HasPrefix(calls[n], "GET ") }

// moved requires that the home has the refs and the rules that near had.
func (r moveRig) moved(path string, refs []string, rules meta.RefRules) {
	r.t.Helper()
	ctx, repo := r.t.Context(), "native:"+path
	if at, err := r.admin(r.near).Repo(ctx, path); err != nil || at.Home != "east" || !reflect.DeepEqual(at.Guards, &api.HomeGuards{Forward: []string{"main"}, Fixed: []string{"refs/tags/*"}}) {
		r.t.Errorf("%s = %+v, %v, want the home east", path, at, err)
	}
	got, err := testhook.Of(r.home).Meta.Refs(ctx, repo)
	names := map[string]bool{}
	for _, ref := range got {
		names[ref.Name] = true
	}
	want := map[string]bool{}
	for _, name := range refs {
		want[name] = true
	}
	if err != nil || !maps.Equal(names, want) {
		r.t.Errorf("%s has at the home %v, %v, want %v", path, names, err, want)
	}
	if there, err := testhook.Of(r.home).Meta.RefRules(ctx, repo); err != nil || !reflect.DeepEqual(there, rules) {
		r.t.Errorf("%s has at the home the rules %+v, %v, want %+v", path, there, err, rules)
	}
}

// TestRepoMoveCanStopAtEachCallAndRunAgain cuts each call of a run, a write after it arrived, and then
// deletes a ref that the home can protect by now. A move that a stop leaves half done could lose a ref, leave the home
// without its rules, or never end.
func TestRepoMoveCanStopAtEachCallAndRunAgain(t *testing.T) {
	t.Parallel()
	r := newMoveRig(t)
	rules := meta.RefRules{Protected: []string{"main", "topic"}, Fixed: []string{"refs/tags/*"}}
	path := r.repo(0)
	code, out, calls := r.record(&moveRun{token: moveToken}, path)
	if code != 0 || !strings.Contains(out, "2 refs, each as in the switch") {
		t.Fatalf("move: exit %d, %s", code, out)
	}
	r.moved(path, []string{"main", "topic"}, rules)
	if code, out := r.run(nil, path); code != 0 || !strings.Contains(out, "is east already") {
		t.Errorf("a move that is done: exit %d, %s", code, out)
	}
	other := r.repo(100)
	after := len(calls) - 1
	for calls[after] != "GET near refs" {
		after--
	}
	back := func(at int) (bool, bool) {
		if at == after {
			home := testhook.Of(r.home).Meta
			main, err := home.Ref(t.Context(), "native:"+other, "main")
			if err == nil {
				_, err = home.MergeRef(t.Context(), "native:"+other, "back", 0, main.Commit)
			}
			if err != nil {
				t.Error(err)
			}
		}
		return false, false
	}
	if code, out := r.run(back, other); code != 1 || !strings.Contains(out, "back is at the home, and was not in the switch") {
		t.Errorf("a ref that came to the home after the switch: exit %d, %s", code, out)
	}
	t.Run("rules of the home", func(t *testing.T) {
		t.Parallel()
		r.keepsRules(t)
	})
	for n := range calls {
		t.Run(fmt.Sprint(n, " ", calls[n]), func(t *testing.T) {
			t.Parallel()
			r := moveRig{t, r.moveServers}
			path := r.repo(n + 1)
			code, out := r.run(func(at int) (bool, bool) { return at == n, !strings.HasPrefix(calls[n], "GET ") }, path)
			if code != 1 {
				t.Errorf("a run without the answer to call %d, %s: exit %d, %s", n, calls[n], code, out)
			}
			if sameAsBefore(calls, n) {
				return
			}
			if strings.HasSuffix(calls[n], "ed-refs") && strings.HasPrefix(calls[n], "PUT ") {
				if code, out, _ := r.record(&moveRun{token: otherToken}, path); code != 1 || !strings.Contains(out, "holds the writes") {
					t.Errorf("another run while a change of the rules can still arrive: exit %d, %s", code, out)
				}
			}
			refs := []string{"main", "topic"}
			if at, err := r.admin(r.near).Repo(t.Context(), path); err != nil {
				t.Fatal(err)
			} else if at.Home == "" {
				near, repo := testhook.Of(r.near).Meta, "native:"+path
				_ = near.HoldMove(t.Context(), repo, moveToken, 0)
				r.write(repo, "late")
				topic, err := near.Ref(t.Context(), repo, "topic")
				if err == nil {
					err = near.MergeDeleteRef(t.Context(), repo, "topic", topic.Generation, meta.WriterMerge, nil)
				}
				if err != nil {
					t.Fatal(err)
				}
				refs = []string{"main", "late"}
			}
			if code, out := r.run(nil, path); code != 0 {
				t.Errorf("the run after a stop at call %d, %s: exit %d, %s", n, calls[n], code, out)
			}
			r.moved(path, refs, rules)
		})
	}
}

// keepsRules lets a run remove the rules of the home only after its grant ended and another run moved the repository, then
// changes the rules behind a run, and then moves to a home with rules that no move set. The command could take the
// protection off a home that people use already.
func (r moveRig) keepsRules(t *testing.T) {
	r.t = t
	rules := meta.RefRules{Protected: []string{"main", "topic"}, Fixed: []string{"refs/tags/*"}}
	home := testhook.Of(r.home).Meta
	put := func(path string, rules meta.RefRules) {
		if err := r.admin(r.home).PutRepo(t.Context(), path, api.PutRepoRequest{Name: "n", Owner: "o"}); err != nil {
			t.Fatal(err)
		}
		if err := home.SetProtectedRefs(t.Context(), "native:"+path, rules.Protected, time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		if err := r.admin(r.home).SetFixedRefs(t.Context(), "native:"+path, rules.Fixed); err != nil {
			t.Fatal(err)
		}
	}
	path := ""
	near, overtaken := testhook.Of(r.near).Meta, false
	for left := 2 * time.Second; !overtaken; left *= 2 {
		path = r.repo(210 + int(left/time.Second))
		put(path, rules)
		end := time.Now().Add(left)
		slow := quartz.NewMock(t)
		slow.Set(end.Add(-rulesLife))
		code, out, _ := r.record(&moveRun{token: moveToken, clk: slow, inside: func(call string) {
			if overtaken || call != "PUT home protected-refs" {
				return
			}
			overtaken = true
			time.Sleep(time.Until(end)) //lint:allow wallclock the home compares the end of the grant with the clock of its database
			if err := near.HoldMove(t.Context(), "native:"+path, moveToken, 0); err != nil {
				t.Error(err)
			}
			if code, out, _ := r.record(&moveRun{token: otherToken}, path); code != 0 {
				t.Errorf("the run after the hold: exit %d, %s", code, out)
			}
		}}, path)
		if code != 1 {
			t.Errorf("a run whose change of the rules came after its grant: exit %d, %s", code, out)
		}
	}
	r.moved(path, []string{"main", "topic"}, rules)
	path = r.repo(209)
	last := func(_ int, call string) {
		if call == "POST near switch" {
			if err := home.SetProtectedRefs(t.Context(), "native:"+path, []string{"main"}, time.Now().Add(time.Hour)); err != nil {
				t.Error(err)
			}
		}
	}
	if code, out, _ := r.record(&moveRun{token: moveToken, before: last}, path); code != 1 || !strings.Contains(out, `the protected refs of the home are ["main"], and were ["main" "topic"] in the switch`) {
		t.Errorf("rules that changed at the home after the switch: exit %d, %s", code, out)
	}
	for n, theirs := range []meta.RefRules{{Protected: []string{"topic"}, Fixed: []string{}}, {Protected: []string{}, Fixed: []string{"refs/other/*"}}} {
		path := r.repo(201 + n)
		put(path, theirs)
		if code, out := r.run(nil, path); code != 1 || !strings.Contains(out, "changes nothing there") {
			t.Errorf("a home with the rules %+v: exit %d, %s", theirs, code, out)
		}
		if got, err := home.RefRules(t.Context(), "native:"+path); err != nil || !reflect.DeepEqual(got, theirs) {
			t.Errorf("the home has the rules %+v, %v, want %+v", got, err, theirs)
		}
	}
	path = r.repo(203)
	if err := testhook.Of(r.near).Meta.SetProtectedRefs(t.Context(), "native:"+path, []string{"refs/heads/main"}, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if code, out := r.run(nil, path); code != 1 || !strings.Contains(out, `"refs/heads/main", which matches no branch`) {
		t.Errorf("a pattern here that the home refuses: exit %d, %s", code, out)
	}
}

// TestRepoMoveStopsWithTheRepositoryInUse covers a run that holds the writes again and again for a land that does not
// end, one that gives a server the key of the other one, and the end of a move.
func TestRepoMoveStopsWithTheRepositoryInUse(t *testing.T) {
	t.Parallel()
	r := newMoveRig(t)
	path := r.repo(1)
	repo := "native:" + path
	flag := func(name string) string { return r.flags[slices.Index(r.flags, name)+1] }
	for _, c := range []struct {
		args []string
		code int
		out  string
	}{
		{[]string{}, 2, "usage"},
		{[]string{"--no-rollback=false", path}, 2, "ignores the hold"},
		{[]string{"--home-key", flag("--key"), path}, 2, "same key"},
		{[]string{"--home-url", fmt.Sprintf("%s/%d/near/", r.front, 3), path}, 2, "same server"},
		{[]string{"--to", "west", path}, 1, "invalid_body"},
	} {
		if code, out := r.run(nil, c.args...); code != c.code || !strings.Contains(out, c.out) {
			t.Errorf("move %v: exit %d, %s, want %d and %q", c.args, code, out, c.code, c.out)
		}
	}
	near := testhook.Of(r.near).Meta
	main, err := near.Ref(t.Context(), repo, "main")
	if err == nil {
		_, err = near.EnqueueLand(t.Context(), meta.LandRequest{ID: "land_00000001", Repo: repo, Ref: "main", Base: main.Commit, Head: main.Commit, Kind: meta.WriterMerge}, time.Now())
	}
	if err != nil {
		t.Fatal(err)
	}
	code, out, calls := r.record(&moveRun{token: moveToken}, path)
	if code != 1 || !strings.Contains(out, "no switch in 3 holds") {
		t.Errorf("a move with an open land: exit %d, %s", code, out)
	}
	holds := 0
	for _, call := range calls {
		if strings.HasSuffix(call, " hold") {
			holds++
		}
	}
	if holds != 6 {
		t.Errorf("%d calls of the hold route, want 3 holds and their ends", holds)
	}
	r.write(repo, "after")
	step := meta.MoveStep{Name: "other", Now: time.Now(), Until: time.Now().Add(time.Hour)}
	if _, err := near.TakeMove(t.Context(), repo, step); err != nil {
		t.Fatal(err)
	}
	if code, out := r.run(nil, path); code != 1 || !strings.Contains(out, "Nothing is lost. Try again after "+step.Until.UTC().Format(time.RFC3339)) || !strings.Contains(out, "works as before. Run the command again after that time") {
		t.Errorf("a move that another step has: exit %d, %s", code, out)
	}
	if err := near.PutMovedRefs(t.Context(), repo, meta.MoveStep{Name: step.Name, Now: step.Now}, nil); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"MOTTE_URL": r.near.URL, "MOTTE_TOKEN": r.near.OperatorGrant(t)}
	for _, want := range []struct {
		code int
		out  string
	}{{0, "to east. The repository there stays, with 2 refs of the move: main topic\n"}, {1, "vcs_not_found"}} {
		var out bytes.Buffer
		if code := runRepo(t.Context(), []string{"abandon-move", path}, func(k string) string { return env[k] }, &out, &out); code != want.code || !strings.Contains(out.String(), want.out) {
			t.Errorf("abandon: exit %d, %s, want %d and %q", code, out.String(), want.code, want.out)
		}
	}
}
