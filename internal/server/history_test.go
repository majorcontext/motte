package server_test

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/testserver"
)

type historyAnswer struct {
	status int
	window struct {
		V          int      `json:"v"`
		Commits    []string `json:"commits"`
		SinceFound bool     `json:"since_found"`
		Complete   bool     `json:"complete"`
	}
	objects map[gitpack.SHA]gitpack.Type
	packs   int
	large   []struct {
		SHA  string `json:"sha"`
		Size int64  `json:"size"`
	}
}

func (e *env) historyPack(token, query string) historyAnswer {
	e.t.Helper()
	req, err := http.NewRequestWithContext(e.t.Context(), http.MethodGet, e.url+"/v1/vcs/history-pack/"+query, nil)
	if err != nil {
		e.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	a := historyAnswer{status: resp.StatusCode, objects: map[gitpack.SHA]gitpack.Type{}}
	if resp.StatusCode != http.StatusOK {
		return a
	}
	if ct := resp.Header.Get("Content-Type"); ct != "application/vnd.motte.history-pack" {
		e.t.Fatalf("content type %q", ct)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Fatal(err)
	}
	for order := 0; ; order++ {
		if len(body) < 1 {
			e.t.Fatal("the answer ends before the end frame")
		}
		tag := body[0]
		if tag == 2 {
			if len(body) != 1 {
				e.t.Fatalf("%d bytes after the end frame", len(body)-1)
			}
			return a
		}
		n := binary.BigEndian.Uint32(body[1:5])
		frame := body[5 : 5+n]
		body = body[5+n:]
		switch {
		case tag == 4 && order == 0:
			if err := json.Unmarshal(frame, &a.window); err != nil {
				e.t.Fatal(err)
			}
		case tag == 5 && order > 0 && a.large == nil:
			objs, err := gitpack.Unpack(e.t.Context(), frame, nil)
			if err != nil {
				e.t.Fatalf("pack %d is not a whole self-contained pack: %v", a.packs, err)
			}
			for _, o := range objs {
				a.objects[gitpack.Hash(o.Type, o.Data)] = o.Type
			}
			a.packs++
		case tag == 6 && order > 0:
			if err := json.Unmarshal(frame, &struct{ Large any }{&a.large}); err != nil {
				e.t.Fatal(err)
			}
		default:
			e.t.Fatalf("frame %d has tag %d out of order", order, tag)
		}
	}
}

// A history pack holds the commits of the window, the trees and small blobs that they add, and the parent side of
// each change, so a diff of the window reads nothing else. A blob over 1 MiB is named with its size instead.
func TestAHistoryPackHoldsTheWindowAndThePreImagesOfItsChanges(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, func(t testing.TB) *testserver.Server { return testserver.Start(t, testserver.WithHistoryPack()) })
	e.want(e.claim("w1", 1, repoText), 200, "")
	node := client.New(e.url, client.StaticGrant(e.nodeGrant("w1", 1)), client.WithBudget(0))
	var all []client.Object
	put := func(t gitpack.Type, data []byte) gitpack.SHA {
		all = append(all, client.Object{Type: t.String(), Data: data})
		return gitpack.Hash(t, data)
	}
	tree := func(entries ...string) gitpack.SHA {
		var b []byte
		slices.Sort(entries)
		for _, en := range entries {
			name, rest, _ := strings.Cut(en, "=")
			mode, sha, _ := strings.Cut(rest, ":")
			s, _ := gitpack.ParseSHA(sha)
			b = append(fmt.Appendf(b, "%s %s\x00", mode, name), s[:]...)
		}
		return put(gitpack.Tree, b)
	}
	blob := func(s string) gitpack.SHA { return put(gitpack.Blob, []byte(s)) }
	entry := func(name, mode string, sha gitpack.SHA) string { return name + "=" + mode + ":" + sha.String() }
	commit := func(t gitpack.SHA, i int, parent ...gitpack.SHA) gitpack.SHA {
		text := "tree " + t.String() + "\n"
		for _, p := range parent {
			text += "parent " + p.String() + "\n"
		}
		return put(gitpack.Commit, fmt.Appendf(nil, "%sauthor a <a@b> %d +0000\ncommitter a <a@b> %d +0000\n\nc%d\n", text, 1700000000+i, 1700000000+i, i))
	}
	big0, big1 := blob(strings.Repeat("0", 3<<19)), blob(strings.Repeat("1", 3<<19))
	f0, f1, f3, g := blob("f0"), blob("f1"), blob("f3"), blob("g")
	a0, a1, a3 := tree(entry("f", "100644", f0)), tree(entry("f", "100644", f1)), tree(entry("f", "100644", f3))
	bt := tree(entry("g", "100644", g))
	r0 := tree(entry("a", "40000", a0), entry("big", "100644", big0))
	r1 := tree(entry("a", "40000", a1), entry("big", "100644", big0))
	r2 := tree(entry("a", "40000", a1), entry("b", "40000", bt), entry("big", "100644", big0))
	r3 := tree(entry("a", "40000", a3), entry("big", "100644", big1))
	c0 := commit(r0, 0)
	c1 := commit(r1, 1, c0)
	c2 := commit(r2, 2, c1)
	c3 := commit(r3, 3, c2)
	for _, o := range all {
		if _, err := node.PutObjects(t.Context(), []client.Object{o}); err != nil {
			t.Fatal(err)
		}
	}
	token := e.nodeGrant("w1", 1)
	a := e.historyPack(token, c3.String()+"?n=2")
	want := map[gitpack.SHA]gitpack.Type{c3: gitpack.Commit, c2: gitpack.Commit, r3: gitpack.Tree, a3: gitpack.Tree, f3: gitpack.Blob,
		r2: gitpack.Tree, a1: gitpack.Tree, f1: gitpack.Blob, bt: gitpack.Tree, g: gitpack.Blob, r1: gitpack.Tree}
	if a.status != 200 || !slices.Equal(a.window.Commits, []string{c3.String(), c2.String()}) || a.window.SinceFound || !a.window.Complete || a.packs != 1 {
		t.Fatalf("n=2 from the tip: status %d, window %+v, %d packs; want 200, the tip and its parent, complete, 1 pack", a.status, a.window, a.packs)
	}
	for sha, typ := range want {
		if a.objects[sha] != typ {
			t.Errorf("the pack lacks %s %s, which the window adds or which is the parent side of a change", typ, sha)
		}
	}
	if len(a.objects) != len(want) {
		t.Errorf("the pack holds %d objects, want %d: no object outside the window and its parent sides", len(a.objects), len(want))
	}
	if len(a.large) != 2 || a.large[0].Size != 3<<19 || !slices.ContainsFunc(a.large, func(l struct {
		SHA  string `json:"sha"`
		Size int64  `json:"size"`
	}) bool {
		return l.SHA == big0.String()
	}) {
		t.Errorf("large list %+v, want the two blobs of 1.5 MiB of the change of big, each with its size", a.large)
	}
	if a := e.historyPack(token, c3.String()+"?n=200&since="+c1.String()); !slices.Equal(a.window.Commits, []string{c3.String(), c2.String()}) || !a.window.SinceFound {
		t.Errorf("since the grandparent: window %+v, want the two newer commits and since found", a.window)
	}
	if a := e.historyPack(token, c3.String()+"?since="+c3.String()); a.status != 200 || len(a.window.Commits) != 0 || a.packs != 0 {
		t.Errorf("since the tip itself: status %d, window %+v, %d packs; want an empty window and no pack", a.status, a.window, a.packs)
	}
	if a := e.historyPack(token, c3.String()+"?n=200"); len(a.window.Commits) != 4 || !a.window.Complete || a.objects[f0] != gitpack.Blob {
		t.Errorf("a window to the root: %+v, root blob held %v; want 4 commits, complete, and the files of the root", a.window, a.objects[f0] == gitpack.Blob)
	}
	for _, q := range []string{c3.String() + "?n=0", c3.String() + "?n=1001", c3.String() + "?since=xyz", "zz"} {
		if a := e.historyPack(token, q); a.status != http.StatusBadRequest {
			t.Errorf("%q: status %d, want 400", q, a.status)
		}
	}
	if a := e.historyPack(token, strings.Repeat("ab", 20)); a.status != http.StatusNotFound {
		t.Errorf("an absent commit: status %d, want 404", a.status)
	}
}

// A history build is bounded: the bounds cut a window from its oldest end and say so, and a build that finds no slot
// answers 503 before the first frame, so the node reads objects one at a time instead.
func TestAHistoryPackIsCutByItsBoundsAndRefusedWhenBuildsAreBusy(t *testing.T) {
	t.Parallel()
	limits := func(queue int) backend {
		return func(t testing.TB) *testserver.Server {
			return testserver.Start(t, testserver.WithHistoryPack(), testserver.WithLimits(testserver.Limits{History: store.HistoryLimits{Jobs: 1, Queue: queue, QueueWait: time.Minute, Deadline: time.Minute, Budget: 64 << 20, PlanBytes: 16 << 20, AnswerBytes: 200}}))
		}
	}
	for _, queue := range []int{1, 0} {
		e := newEnvOn(t, limits(queue))
		e.want(e.claim("w1", 1, repoText), 200, "")
		node := client.New(e.url, client.StaticGrant(e.nodeGrant("w1", 1)), client.WithBudget(0))
		tree := gitpack.Hash(gitpack.Tree, nil)
		c0 := []byte("tree " + tree.String() + "\nauthor a <a@b> 1 +0000\ncommitter a <a@b> 1 +0000\n\nc0\n")
		c1 := []byte("tree " + tree.String() + "\nparent " + gitpack.Hash(gitpack.Commit, c0).String() + "\nauthor a <a@b> 2 +0000\ncommitter a <a@b> 2 +0000\n\nc1\n")
		for _, o := range []client.Object{{Type: "tree"}, {Type: "commit", Data: c0}, {Type: "commit", Data: c1}} {
			if _, err := node.PutObjects(t.Context(), []client.Object{o}); err != nil {
				t.Fatal(err)
			}
		}
		a := e.historyPack(e.nodeGrant("w1", 1), gitpack.Hash(gitpack.Commit, c1).String())
		switch {
		case queue == 0 && a.status != http.StatusServiceUnavailable:
			t.Errorf("no queue: status %d, want 503", a.status)
		case queue == 1 && (a.status != 200 || len(a.window.Commits) != 1 || a.window.Complete):
			t.Errorf("an answer bound below 2 commits: status %d, window %+v; want the tip alone and not complete", a.status, a.window)
		}
	}
}

func TestAHistoryPackSendsItsWindowBeforeItsFirstPackIsReady(t *testing.T) {
	t.Parallel()
	var armed atomic.Bool
	blocked, gate := make(chan struct{}, 1), make(chan struct{})
	e := newEnvOn(t, func(t testing.TB) *testserver.Server {
		return testserver.Start(t, testserver.WithHistoryPack(), testserver.WithFaults(testserver.Faults{BucketGet: func(ctx context.Context, key string) error {
			if strings.HasSuffix(key, ".sz") {
				armed.Store(true)
			}
			if armed.Load() && strings.HasSuffix(key, ".pack") {
				select {
				case blocked <- struct{}{}:
				default:
				}
				select {
				case <-gate:
				case <-ctx.Done():
				}
			}
			return nil
		}}))
	})
	open := sync.OnceFunc(func() { close(gate) })
	defer open()
	e.want(e.claim("w1", 1, repoText), 200, "")
	node := client.New(e.url, client.StaticGrant(e.nodeGrant("w1", 1)), client.WithBudget(0))
	data := []byte("a blob in a pack of its own\n")
	sha := gitpack.Hash(gitpack.Blob, data)
	tree := append([]byte("100644 f\x00"), sha[:]...)
	c := []byte("tree " + gitpack.Hash(gitpack.Tree, tree).String() + "\nauthor a <a@b> 1 +0000\ncommitter a <a@b> 1 +0000\n\nc\n")
	for _, objs := range [][]client.Object{{{Type: "blob", Data: data}}, {{Type: "tree", Data: tree}, {Type: "commit", Data: c}}} {
		if _, err := node.PutObjects(t.Context(), objs); err != nil {
			t.Fatal(err)
		}
	}
	e.Settle()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, e.url+"/v1/vcs/history-pack/"+gitpack.Hash(gitpack.Commit, c).String(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+e.nodeGrant("w1", 1))
	head, end := make(chan error, 1), make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			head <- err
			end <- err
			return
		}
		defer func() { _ = resp.Body.Close() }()
		body := bufio.NewReader(resp.Body)
		f, err := api.ReadHistoryFrame(body)
		if err == nil && f.Tag != api.FrameHistoryWindow {
			err = fmt.Errorf("the first frame has the tag %d", f.Tag)
		}
		head <- err
		for err == nil && f.Tag != api.FrameEnd {
			if f, err = api.ReadHistoryFrame(body); err == nil && f.Tag == api.FrameError {
				err = fmt.Errorf("an error frame: %+v", f.Err)
			}
		}
		end <- err
	}()
	select {
	case <-blocked:
	case err := <-end:
		t.Fatalf("the build read no pack after the plan: %v", err)
	}
	if err := <-head; err != nil {
		t.Fatal(err)
	}
	open()
	// A window frame that waits for the first pack comes only when the deadline of the build ends the answer with an error.
	if err := <-end; err != nil {
		t.Fatalf("the window frame did not come before the first pack: %v", err)
	}
}

func TestAServerWithTheHistoryPackSwitchOffAnswersLikeAServerWithoutTheRoute(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, sqliteBackend)
	e.want(e.claim("w1", 1, repoText), 200, "")
	c := []byte("tree " + gitpack.Hash(gitpack.Tree, nil).String() + "\nauthor a <a@b> 1 +0000\ncommitter a <a@b> 1 +0000\n\nc\n")
	node := client.New(e.url, client.StaticGrant(e.nodeGrant("w1", 1)), client.WithBudget(0))
	if _, err := node.PutObjects(t.Context(), []client.Object{{Type: "tree"}, {Type: "commit", Data: c}}); err != nil {
		t.Fatal(err)
	}
	if a := e.historyPack(e.nodeGrant("w1", 1), gitpack.Hash(gitpack.Commit, c).String()); a.status != http.StatusNotFound {
		t.Errorf("a history pack request with the switch off got %d, want 404", a.status)
	}
}

func TestTheSinceCheckOfAHistoryPackGrowsTheReservationOfItsRequest(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	srv := server.New(server.Config{Meta: testhook.Of(ts).Meta, Bucket: testhook.Of(ts).Bucket, Verifier: testhook.Of(ts).Verifier, HistoryPack: true})
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(web.Close)
	if _, err := client.New(web.URL, client.StaticGrant(ts.OperatorGrant(t)), client.WithBudget(0)).Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repoText}); err != nil {
		t.Fatal(err)
	}
	node := client.New(web.URL, client.StaticGrant(ts.NodeGrant(t, "w1", 1, repoText)), client.WithBudget(0))
	root := func(msg string) []byte {
		return []byte("tree " + gitpack.Hash(gitpack.Tree, nil).String() + "\nauthor a <a@b> 1 +0000\ncommitter a <a@b> 1 +0000\n\n" + msg + "\n")
	}
	since, tip := root(strings.Repeat("x", 3<<20)), root("tip")
	if _, err := node.PutObjects(t.Context(), []client.Object{{Type: "tree"}, {Type: "commit", Data: since}, {Type: "commit", Data: tip}}); err != nil {
		t.Fatal(err)
	}
	server.HoldBudget(t, srv, store.MemoryBudget-6<<20)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan int, 1)
	go func() {
		status := -1
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, web.URL+"/v1/vcs/history-pack/"+gitpack.Hash(gitpack.Commit, tip).String()+"?since="+gitpack.Hash(gitpack.Commit, since).String(), nil)
		if err == nil {
			req.Header.Set("Authorization", "Bearer "+ts.NodeGrant(t, "w1", 1, repoText))
			if resp, err := http.DefaultClient.Do(req); err == nil {
				status = resp.StatusCode
				_ = resp.Body.Close()
			}
		}
		done <- status
	}()
	for !server.BudgetWaited(srv) {
		select {
		case status := <-done:
			t.Fatalf("a since check of a commit of 3 MiB with 6 MiB of the budget free answered %d and grew nothing", status)
		default:
			runtime.Gosched()
		}
	}
}
