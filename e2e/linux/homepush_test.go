//go:build linux

package linux_test

import (
	"bufio"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity/devicekey"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/testserver"
)

// front is a proxy before a server. A gate sees each request first and answers it when it returns true.
type front struct {
	*httptest.Server
	to   atomic.Pointer[httputil.ReverseProxy]
	gate atomic.Pointer[func(w http.ResponseWriter, q *http.Request) bool]
}

func newFront(t *testing.T) *front {
	t.Helper()
	testcount.Add(t, testcount.Servers)
	f := &front{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		if g := f.gate.Load(); g == nil || !(*g)(w, q) {
			f.to.Load().ServeHTTP(w, q)
		}
	}))
	t.Cleanup(f.Close)
	return f
}

func (f *front) proxy(t *testing.T, to string) {
	t.Helper()
	u, err := url.Parse(to)
	mustf(t, err, "URL of a server")
	f.to.Store(httputil.NewSingleHostReverseProxy(u))
}

func (f *front) set(gate func(w http.ResponseWriter, q *http.Request) bool) { f.gate.Store(&gate) }

// lostSwap counts the swaps that a server got, and holds the status of the answer that was cut.
type lostSwap struct{ swaps, status atomic.Int32 }

// loseTheFirstSwap lets the server move the ref and cuts the connection before the answer.
func (f *front) loseTheFirstSwap() *lostSwap {
	var lost lostSwap
	f.set(func(_ http.ResponseWriter, q *http.Request) bool {
		if !isPut(q, "/v1/vcs/refs/") || lost.swaps.Add(1) > 1 {
			return false
		}
		answer := httptest.NewRecorder()
		f.to.Load().ServeHTTP(answer, q)
		lost.status.Store(int32(answer.Code))
		panic(http.ErrAbortHandler)
	})
	return &lost
}

func isPut(q *http.Request, path string) bool {
	return q.Method == http.MethodPut && strings.HasPrefix(q.URL.Path, path)
}

// TestJJPushesThroughTheDaemonToAHomeOnAnotherServer pushes three commits with the jj of MOTTE_TEST_JJ over a mount of
// the motte-vfsd of the commit: one push that nothing disturbs, one whose upload to the home stalls while a snapshot
// runs in the workspace, and one that loses the answer of each server after the ref moved.
func TestJJPushesThroughTheDaemonToAHomeOnAnotherServer(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		transporttest.SkipOrFail(t, requireEnv, "the test mounts FUSE and overlayfs and needs root")
	}
	jj, vfsd := binary(t, "MOTTE_TEST_JJ", ""), newVFSD(t)

	const path, repo = "repo_00000000000000000000000001", "native:repo_00000000000000000000000001"
	patient := client.WithBudget(0)
	homeFront, nearFront := newFront(t), newFront(t)
	priv, err := signing.Generate()
	mustf(t, err, "key of the server")
	key := grant.Signer{Kid: signing.KeyID("sk_", priv.Public()), Key: priv}
	keys := &devicekey.Verifier{Now: time.Now}
	home := testserver.Start(t, testserver.InMemory(), testserver.WithAudience(homeFront.URL), testserver.WithDeviceKeys(keys))
	keys.Keys = testhook.Of(home).Meta
	homeFront.proxy(t, home.URL)
	near := testserver.Start(t, testserver.InMemory(), testserver.WithHistory(), testserver.WithHomeAt("east", homeFront.URL, key),
		testserver.WithLimits(testserver.Limits{HomeWait: 100 * time.Millisecond, HomeCall: time.Minute}))
	nearFront.proxy(t, near.URL)

	homeOp := client.New(home.URL, client.StaticGrant(home.OperatorGrant(t)), patient)
	mustf(t, homeOp.PutRepo(t.Context(), path, api.PutRepoRequest{Name: "n", Owner: "o"}), "repository at the home")
	_, err = homeOp.CreateKey(t.Context(), api.CreateKeyRequest{Principal: "west", PublicKey: base64.StdEncoding.EncodeToString(priv.Public().Raw()), Class: "server", Scopes: []string{"read", "write"}, Repos: []string{repo}})
	mustf(t, err, "key at the home")

	var objs []gitpack.Object
	blob := put(t, &objs, gitpack.Blob, []byte("one\n"))
	tree := put(t, &objs, gitpack.Tree, store.EncodeTree([]store.Entry{{Name: "a", Mode: 0o100644, SHA: blob}}))
	base := put(t, &objs, gitpack.Commit, []byte("tree "+tree.String()+"\nauthor a <a@x> 1700000000 +0000\ncommitter a <a@x> 1700000000 +0000\n\nm\n")).String()
	_, err = homeOp.Claim(t.Context(), "seed", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo})
	mustf(t, err, "claim at the home")
	seed := client.StaticGrant(home.NodeGrant(t, "seed", 1, repo))
	mustf(t, (&store.HTTPStore{BaseURL: home.URL, Grant: seed}).PutObjects(t.Context(), objs), "put the base")
	seeder := client.New(home.URL, seed, patient)
	first, err := seeder.Ref(t.Context(), "main")
	mustf(t, err, "the first main of the home")
	_, err = seeder.SwapRef(t.Context(), "main", first.Generation, base)
	mustf(t, err, "main at the home")

	op := client.New(near.URL, client.StaticGrant(near.OperatorGrant(t)), patient)
	mustf(t, op.PutRepo(t.Context(), path, api.PutRepoRequest{Name: "n", Owner: "o", Home: "east", Guards: &api.HomeGuards{Forward: []string{"main"}, Fixed: []string{}}}), "repository with a home")
	_, err = op.Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo})
	mustf(t, err, "claim")
	node := near.NodeGrant(t, "w1", 1, repo)
	reader := client.New(near.URL, client.StaticGrant(node), patient)
	for {
		if _, err = reader.Ref(t.Context(), "main"); !errors.Is(err, client.ErrHomeCopying) {
			break
		}
	}
	mustf(t, err, "read main through the near server")

	wk := startWorkspace(t, vfsd, jj, nearFront.URL, repo, base, node, "--origin-native", "--origin-default-branch", "main", "--origin-branch", "main")
	commit := func(rev string) string {
		return wk.jj("log", "--ignore-working-copy", "-r", rev, "--no-graph", "-T", "commit_id")
	}
	change := func(name string) string {
		t.Helper()
		wk.jj("new", "main", "-m", name)
		mustf(t, os.WriteFile(filepath.Join(wk.ws, name), []byte(name), 0o644), "write in the workspace")
		wk.jj("bookmark", "create", name, "-r", "@")
		return commit(name)
	}
	homeReader := client.New(home.URL, client.StaticGrant(home.ReadGrant(t, repo)), patient)
	arrived := func(name, want string) {
		t.Helper()
		ref, err := homeReader.Ref(t.Context(), name)
		mustf(t, err, "%s at the home", name)
		if ref.Commit != want || commit(name+"@origin") != want {
			t.Errorf("%s is %s at the home and %s in jj, want %s", name, ref.Commit, commit(name+"@origin"), want)
		}
	}

	want := change("plain")
	if out := wk.jj("motte", "push", "-b", "plain"); !strings.Contains(out, "Sending to east") {
		t.Errorf("the push does not name the home:\n%s", out)
	}
	arrived("plain", want)

	want = change("slow")
	stalled, free := make(chan struct{}), make(chan struct{})
	stall, release := sync.OnceFunc(func() { close(stalled) }), sync.OnceFunc(func() { close(free) })
	defer release()
	homeFront.set(func(_ http.ResponseWriter, q *http.Request) bool {
		if isPut(q, "/v1/vcs/packs/") {
			stall()
			<-free
		}
		return false
	})
	push := wk.command("motte", "push", "-b", "slow")
	stderr, err := push.StderrPipe()
	mustf(t, err, "stderr of the push")
	mustf(t, push.Start(), "start the push")
	ended := false
	defer func() {
		if !ended {
			_ = push.Process.Kill()
			_ = push.Wait()
		}
	}()
	var said strings.Builder
	waited := false
	for lines := bufio.NewScanner(stderr); lines.Scan(); {
		said.WriteString(lines.Text() + "\n")
		if waited || !strings.Contains(lines.Text(), "Still sending slow to east") {
			continue
		}
		waited = true
		<-stalled
		mustf(t, os.WriteFile(filepath.Join(wk.ws, "during"), []byte("during"), 0o644), "write during the push")
		if out := wk.jj("motte", "snapshot"); !strings.Contains(out, `"snapshot":true`) {
			t.Errorf("no snapshot during the push: %s", out)
		}
		release()
	}
	err = push.Wait()
	ended = true
	if err != nil || !waited {
		t.Fatalf("the slow push: %v, waited %v\n%s", err, waited, said.String())
	}
	arrived("slow", want)
	if now := commit("slow"); now == want {
		t.Errorf("the push took the bookmark back to the commit from before the snapshot")
	}

	want = change("lost")
	atHome, atNear := homeFront.loseTheFirstSwap(), nearFront.loseTheFirstSwap()
	wk.jj("motte", "push", "-b", "lost")
	arrived("lost", want)
	for server, lost := range map[string]*lostSwap{"home": atHome, "near server": atNear} {
		if n, status := lost.swaps.Load(), lost.status.Load(); n != 1 || status != http.StatusOK {
			t.Errorf("the %s got %d swaps and answered the first with %d, want one swap and 200", server, n, status)
		}
	}
	wk.stop(t)
}
