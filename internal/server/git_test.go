package server_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/majorcontext/motte/internal/server/servertest"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/pktline"
	"github.com/majorcontext/motte/internal/server"
	"github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/internal/testhook"
	"github.com/majorcontext/motte/testserver"
)

func TestSmallRequestsNeedLittleMemory(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	srv := server.New(server.Config{Meta: testhook.Of(ts).Meta, Bucket: testhook.Of(ts).Bucket, Verifier: testhook.Of(ts).Verifier})
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(web.Close)
	ts.URL = web.URL
	e := servertest.EnvOf(t, ts)
	path, err := e.Client(e.OperatorToken()).CreateRepo(context.Background(), "widgets", "o1")
	if err != nil {
		t.Fatal(err)
	}
	g := &servertest.GitEnv{Env: e, Path: path, Text: "native:" + path}
	w, r := g.Clone(g.WriteGrant(t, g.Text)), g.Clone(g.ReadToken(g.Text))
	g.Commit(w, "a.txt", "a")
	server.HoldBudget(t, srv, store.MemoryBudget-100<<20)
	patient := []string{"-c", "http.lowSpeedLimit=1", "-c", "http.lowSpeedTime=30"}
	g.Git(w, true, append(patient, "push", "-q", "origin", "HEAD:main")...)
	g.Git(r, true, append(patient, "fetch", "-q", "origin")...)
	g.Git(w, true, "commit", "-q", "--allow-empty", "-m", "b")
	g.Git(w, true, append(patient, "push", "-q", "origin", "HEAD:main")...)
	server.HoldBudget(t, srv, 90<<20)
	g.Git(r, true, append(patient, "fetch", "-q", "origin")...)
	g.Git(w, true, "commit", "-q", "--allow-empty", "-m", "c")
	g.Git(w, true, append(patient, "push", "-q", "origin", "HEAD:main")...)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	c := client.New(web.URL, client.StaticGrant(g.ReadToken(g.Text)))
	ref, err := c.Ref(ctx, "main")
	if err != nil {
		t.Fatal(err)
	}
	commit, err := c.Commit(ctx, ref.Commit)
	if err != nil {
		t.Errorf("commit read: %v", err)
	}
	if _, err := c.Trees(ctx, commit.Tree, 0); err != nil {
		t.Errorf("tree read: %v", err)
	}
	if _, err := c.Object(ctx, ref.Commit); err != nil {
		t.Errorf("object read: %v", err)
	}
}

func TestTheMemoryBudgetAndTheFetchSlotsOnOneServer(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	srv := server.New(server.Config{Meta: testhook.Of(ts).Meta, Bucket: testhook.Of(ts).Bucket, Verifier: testhook.Of(ts).Verifier, Limits: server.Limits{FetchLarge: 1, FetchSlots: 1}})
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(web.Close)
	ts.URL = web.URL
	l := newLandEnv(t, &env{Server: ts, Stack: testhook.Of(ts), t: t, url: web.URL, cp: ts.Operator, node: ts.Node})
	t.Run("a land finishes while requests hold the memory budget", func(t *testing.T) {
		var o objSet
		c1 := o.commit(map[string]string{"f1": "1"}, "", "one", l.root)
		c2 := o.commit(map[string]string{"f2": "2"}, "", "two", l.root)
		o.upload(t, l.env, l.repo)
		if _, err := l.land(l.merge, "main", l.root, c1); err != nil {
			t.Fatal(err)
		}
		server.HoldBudget(t, srv, store.MemoryBudget)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		if _, err := l.merge.Land(ctx, l.repo, api.LandRequest{Ref: "main", Base: l.root, Head: c2}); err != nil {
			t.Errorf("a rebase while requests hold the whole memory budget: %v", err)
		}
	})
	t.Run("large fetches take turns and all finish", func(t *testing.T) {
		var body bytes.Buffer
		pw := pktline.NewWriter(&body)
		pw.Linef("command=fetch\n")
		pw.Delim()
		pw.Linef("want %s\n", l.root)
		pw.Linef("done\n")
		pw.Flush()
		token := l.ReadGrant(t, l.repo)
		var wg sync.WaitGroup
		status := make([]int, 6)
		for i := range status {
			wg.Add(1)
			go func() {
				defer wg.Done()
				req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/git/gh/acme/widgets.git/git-upload-pack", bytes.NewReader(body.Bytes()))
				req.Header.Set("Git-Protocol", "version=2")
				req.Header.Set("Authorization", "Bearer "+token)
				if resp, err := http.DefaultClient.Do(req); err == nil {
					status[i] = resp.StatusCode
					_ = resp.Body.Close()
				}
			}()
		}
		wg.Wait()
		for i, s := range status {
			if s != http.StatusOK {
				t.Errorf("fetch %d answered %d, want 200", i, s)
			}
		}
	})
}

func TestABlobStreamNeedsLittleMemoryAndEndsWithItsError(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	srv := server.New(server.Config{Meta: testhook.Of(ts).Meta, Bucket: testhook.Of(ts).Bucket, Verifier: testhook.Of(ts).Verifier})
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(web.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	if _, err := client.New(web.URL, client.StaticGrant(ts.OperatorGrant(t))).Claim(ctx, "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repoText}); err != nil {
		t.Fatal(err)
	}
	node := client.New(web.URL, client.StaticGrant(ts.NodeGrant(t, "w1", 1, repoText)), client.WithBudget(0))
	var objs []client.Object
	var shas []string
	for i := range 1000 {
		data := fmt.Appendf(nil, "%d %s", i, strings.Repeat("blob body ", 400))
		objs = append(objs, client.Object{Type: "blob", Data: data})
		shas = append(shas, gitpack.Hash(gitpack.Blob, data).String())
	}
	tree, err := node.PutObjects(ctx, []client.Object{{Type: "tree", Data: nil}})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < len(objs); i += 250 {
		if _, err := node.PutObjects(ctx, objs[i:i+250]); err != nil {
			t.Fatal(err)
		}
	}
	server.HoldBudget(t, srv, store.MemoryBudget-14<<20)
	n := 0
	err = node.BlobStream(ctx, shas, func(sha string, data []byte) error {
		if sha != shas[n] || !bytes.Equal(data, objs[n].Data) {
			t.Errorf("blob %d of the stream is %s with %d bytes", n, sha, len(data))
		}
		n++
		return nil
	})
	if err != nil || n != len(shas) {
		t.Fatalf("a stream of %d blobs of 4 KiB with 14 MiB of the memory budget left = %d blobs, %v", len(shas), n, err)
	}
	if err := node.BlobStream(ctx, nil, func(string, []byte) error { return errors.New("a blob for no name") }); err != nil {
		t.Errorf("a stream of no name = %v, want success", err)
	}
	n = 0
	err = node.BlobStream(ctx, append(shas[:3:3], tree[0], shas[4]), func(string, []byte) error { n++; return nil })
	if !errors.Is(err, client.ErrObjectInvalid) || n != 3 {
		t.Errorf("a stream whose fourth name is a tree = %d blobs, %v, want 3 blobs and ErrObjectInvalid", n, err)
	}
	n = 0
	err = node.BlobStream(ctx, []string{shas[0], strings.Repeat("ab", 20)}, func(string, []byte) error { n++; return nil })
	if !errors.Is(err, client.ErrNotFound) || n != 1 {
		t.Errorf("a stream whose second name is absent = %d blobs, %v, want 1 blob and ErrNotFound", n, err)
	}
}

type stuckWriter struct {
	header  http.Header
	ctx     context.Context
	n       int
	blocked chan struct{}
	once    sync.Once
}

func (w *stuckWriter) Header() http.Header { return w.header }

func (w *stuckWriter) WriteHeader(int) {}

func (w *stuckWriter) Flush() {}

func (w *stuckWriter) Write(p []byte) (int, error) {
	if w.n += len(p); w.n > 100<<10 {
		w.once.Do(func() { close(w.blocked) })
		<-w.ctx.Done()
		return 0, syscall.EPIPE
	}
	return len(p), nil
}

// TestAStreamThatItsClientStopsReadingReleasesItsReservation: a client that stops reading a stream, as a build that a
// user interrupts, must not keep its reservation of the memory budget.
func TestAStreamThatItsClientStopsReadingReleasesItsReservation(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	srv := server.New(server.Config{Meta: testhook.Of(ts).Meta, Bucket: testhook.Of(ts).Bucket, Verifier: testhook.Of(ts).Verifier})
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(web.Close)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := client.New(web.URL, client.StaticGrant(ts.OperatorGrant(t))).Claim(ctx, "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repoText}); err != nil {
		t.Fatal(err)
	}
	token := ts.NodeGrant(t, "w1", 1, repoText)
	var objs []client.Object
	var names []string
	for j := range 8 {
		data := append(fmt.Appendf(nil, "%d ", j), bytes.Repeat([]byte("stream "), 75000)...)
		objs = append(objs, client.Object{Type: "blob", Data: data})
		names = append(names, fmt.Sprintf("%q", gitpack.Hash(gitpack.Blob, data).String()))
	}
	if _, err := client.New(web.URL, client.StaticGrant(token), client.WithBudget(0)).PutObjects(ctx, objs); err != nil {
		t.Fatal(err)
	}
	rctx, stop := context.WithCancel(ctx)
	defer stop()
	req := httptest.NewRequestWithContext(rctx, http.MethodPost, "/v1/vcs/blobs/stream", strings.NewReader(`{"shas":[`+strings.Join(names, ",")+`]}`))
	req.Header.Set("Authorization", "Bearer "+token)
	w := &stuckWriter{header: http.Header{}, ctx: rctx, blocked: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = recover() }()
		srv.Handler().ServeHTTP(w, req)
	}()
	<-w.blocked
	busy, free := canceled(ctx), error(nil)
	if free = server.BudgetFree(busy, srv); free == nil {
		t.Error("the stream holds no reservation while its client does not read")
	}
	stop()
	<-done
	if err := server.BudgetFree(ctx, srv); err != nil {
		t.Errorf("the memory budget is not free after the client of a stream stopped reading it: %v", err)
	}
}

func canceled(parent context.Context) context.Context {
	ctx, cancel := context.WithCancel(parent)
	cancel()
	return ctx
}
