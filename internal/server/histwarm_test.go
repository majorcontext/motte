package server_test

import (
	"context"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/testserver"
)

func TestALogPageHoldsTheMemoryOfItsWarmUpWithItsOwnAndReturnsBoth(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	gate := &packGate{Store: testhook.Of(ts).Bucket, entered: make(chan struct{}), release: make(chan struct{})}
	srv := server.New(server.Config{Meta: testhook.Of(ts).Meta, Bucket: gate, Verifier: testhook.Of(ts).Verifier, History: true})
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(web.Close)
	if _, err := client.New(web.URL, client.StaticGrant(ts.OperatorGrant(t))).Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repoText}); err != nil {
		t.Fatal(err)
	}
	node := client.New(web.URL, client.StaticGrant(ts.NodeGrant(t, "w1", 1, repoText)))
	blob := gitpack.Hash(gitpack.Blob, []byte("x"))
	objs := []client.Object{{Type: "blob", Data: []byte("x")}}
	parent := ""
	var tip string
	for i := range 6 {
		name := fmt.Sprintf("f%d", i)
		tree := append([]byte("100644 "+name+"\x00"), blob[:]...)
		treeID := gitpack.Hash(gitpack.Tree, tree)
		body := "tree " + treeID.String() + "\n"
		if parent != "" {
			body += "parent " + parent + "\n"
		}
		body += "author a <a@b> 1 +0000\ncommitter a <a@b> 1 +0000\n\nc" + name + "\n"
		objs = append(objs, client.Object{Type: "tree", Data: tree}, client.Object{Type: "commit", Data: []byte(body)})
		parent = gitpack.Hash(gitpack.Commit, []byte(body)).String()
		tip = parent
	}
	if _, err := node.PutObjects(t.Context(), objs); err != nil {
		t.Fatal(err)
	}
	cold := server.New(server.Config{Meta: testhook.Of(ts).Meta, Bucket: gate, Verifier: testhook.Of(ts).Verifier, History: true})
	coldWeb := httptest.NewServer(cold.Handler())
	t.Cleanup(coldWeb.Close)
	read := client.New(coldWeb.URL, client.StaticGrant(ts.ReadGrant(t, repoText)))
	gate.arm.Store(true)
	done := make(chan error, 1)
	go func() {
		l, err := read.Log(t.Context(), tip, client.LogOptions{Limit: 6, Changes: true})
		if err == nil && len(l.Commits) != 6 {
			err = fmt.Errorf("log = %d commits, want 6", len(l.Commits))
		}
		done <- err
	}()
	<-gate.entered
	const page, warm = 16 << 20, 12 << 20
	if !server.TryBudget(cold, store.MemoryBudget-page-warm) {
		t.Error("a log page with changes holds less than the memory of the page and of its warm-up")
	}
	if server.TryBudget(cold, store.MemoryBudget-page-warm+1) {
		t.Error("a log page with changes holds no more than the memory of the page: its warm-up has none of its own")
	}
	close(gate.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := server.BudgetFree(t.Context(), cold); err != nil {
		t.Fatalf("the memory budget after a page with a warm-up: %v", err)
	}
}

type packGate struct {
	bucket.Store
	arm     atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (g *packGate) Get(ctx context.Context, key string) ([]byte, error) {
	g.hold(ctx, key)
	return g.Store.Get(ctx, key)
}

func (g *packGate) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	g.hold(ctx, key)
	return g.Store.GetRange(ctx, key, off, n)
}

func (g *packGate) hold(ctx context.Context, key string) {
	if strings.HasSuffix(key, ".pack") && g.arm.CompareAndSwap(true, false) {
		close(g.entered)
		select {
		case <-g.release:
		case <-ctx.Done():
		}
	}
}
