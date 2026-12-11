package server_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/testserver"
)

func TestALogPageWarmsWithMemoryThatItDoesNotNeedAndAnswersTheSameRowsWithoutIt(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	srv := server.New(server.Config{Meta: testhook.Of(ts).Meta, Bucket: testhook.Of(ts).Bucket, Verifier: testhook.Of(ts).Verifier, History: true})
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
	cold := server.New(server.Config{Meta: testhook.Of(ts).Meta, Bucket: testhook.Of(ts).Bucket, Verifier: testhook.Of(ts).Verifier, History: true})
	coldWeb := httptest.NewServer(cold.Handler())
	t.Cleanup(coldWeb.Close)
	read := client.New(coldWeb.URL, client.StaticGrant(ts.ReadGrant(t, repoText)))
	page := func() []string {
		t.Helper()
		l, err := read.Log(t.Context(), tip, client.LogOptions{Limit: 6, Changes: true})
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, c := range l.Commits {
			ids = append(ids, c.ID+" "+c.State)
		}
		return ids
	}
	counts := func() map[string]int {
		res, err := http.Get(coldWeb.URL + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = res.Body.Close() }()
		b, _ := io.ReadAll(res.Body)
		out := map[string]int{}
		for _, l := range strings.Split(string(b), "\n") {
			var o string
			var n int
			if _, err := fmt.Sscanf(l, "motte_history_warm_total{outcome=%q} %d", &o, &n); err == nil {
				out[o] = n
			}
		}
		return out
	}
	warmed := page()
	if got := counts(); got["ran"]+got["stopped"] != 1 || got["skipped"]+got["panic"] != 0 {
		t.Errorf("warm-ups after a page with changes: %v, want one that ran or was stopped", got)
	}
	if err := server.BudgetFree(t.Context(), cold); err != nil {
		t.Fatalf("the memory budget after a page with a warm-up: %v", err)
	}
	server.HoldBudget(t, cold, store.MemoryBudget-20<<20)
	if got := page(); !slices.Equal(got, warmed) {
		t.Errorf("a page with no memory for a warm-up = %v, want the rows of the page with one %v", got, warmed)
	}
	if got := counts(); got["skipped"] != 1 || got["ran"]+got["stopped"] != 1 {
		t.Errorf("warm-ups after a page that had no memory for one: %v, want one skipped", got)
	}
}
