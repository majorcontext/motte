package server_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/testserver"
)

func smallEnv(t *testing.T) *env {
	t.Helper()
	ts := testserver.Start(t, testserver.WithPostgres(""), testserver.WithSmallCommit(), testserver.WithNodeKeys())
	return newEnvOn(t, func(testing.TB) *testserver.Server { return ts })
}

func treeOf(name string, blob gitpack.SHA) []byte {
	return append([]byte("100644 "+name+"\x00"), blob[:]...)
}

func commitOf(tree, parent gitpack.SHA, msg string) []byte {
	p := ""
	if parent != (gitpack.SHA{}) {
		p = "parent " + parent.String() + "\n"
	}
	return []byte(fmt.Sprintf("tree %s\n%sauthor a <a@b.c> 1 +0000\ncommitter a <a@b.c> 1 +0000\n\n%s\n", tree, p, msg))
}

type smallChain struct {
	body  []byte
	items []api.CommitSmallItem
}

func (c *smallChain) git(t gitpack.Type, data []byte) gitpack.SHA {
	sha := gitpack.Hash(t, data)
	c.items = append(c.items, api.CommitSmallItem{Scope: "repo", Kind: "git", ID: sha.String(), Type: t.String(), Offset: len(c.body), Length: len(data)})
	c.body = append(c.body, data...)
	return sha
}

func (c *smallChain) op(kind, id string, data []byte) {
	c.items = append(c.items, api.CommitSmallItem{Scope: "workspace", Kind: kind, ID: id, Offset: len(c.body), Length: len(data)})
	c.body = append(c.body, data...)
}

func (c *smallChain) request(id string, epoch uint64, expect int64, heads ...string) api.CommitSmallRequest {
	sum := sha256.Sum256(c.body)
	return api.CommitSmallRequest{ID: id, Digest: hex.EncodeToString(sum[:]), Epoch: epoch, ExpectGeneration: expect, Heads: heads, Items: append([]api.CommitSmallItem(nil), c.items...), Body: base64.StdEncoding.EncodeToString(c.body)}
}

const (
	opOne = "00000000000000000000000000000001"
	opTwo = "00000000000000000000000000000002"
)

func seedBase(t *testing.T, e *env, tok string) (blob, tree, commit gitpack.SHA) {
	t.Helper()
	b := []byte("base\n")
	blob = gitpack.Hash(gitpack.Blob, b)
	tr := treeOf("f", blob)
	tree = gitpack.Hash(gitpack.Tree, tr)
	cm := commitOf(tree, gitpack.SHA{}, "base")
	commit = gitpack.Hash(gitpack.Commit, cm)
	_, err := e.Client(tok).PutObjects(context.Background(), []client.Object{{Type: "blob", Data: b}, {Type: "tree", Data: tr}, {Type: "commit", Data: cm}})
	if err != nil {
		t.Fatal(err)
	}
	return
}

func editChain(base gitpack.SHA, tag string) (*smallChain, gitpack.SHA) {
	c := &smallChain{}
	blob := c.git(gitpack.Blob, []byte("edit "+tag+"\n"))
	tree := c.git(gitpack.Tree, treeOf("f", blob))
	commit := c.git(gitpack.Commit, commitOf(tree, base, "edit "+tag))
	c.op("operations", opOne, []byte("operation-"+tag))
	c.op("views", opTwo, []byte("view-"+tag))
	return c, commit
}

func TestSmallCommitPublishesAndReads(t *testing.T) {
	t.Parallel()
	e := smallEnv(t)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	tok := e.nodeGrant("ws1", 1)
	_, _, base := seedBase(t, e, tok)
	c, commit := editChain(base, "one")
	r := e.call(http.MethodPost, "/v1/vcs/commit-small", tok, c.request("c1", 1, 0, opOne))
	e.want(r, 200, "")
	if r.body["generation"] != float64(1) || r.body["repeat"] != false {
		t.Fatalf("receipt = %v", r.body)
	}
	cl := e.Client(tok)
	if has, err := cl.Has(context.Background(), []string{commit.String()}); err != nil || !has[0] {
		t.Fatalf("has = %v, %v", has, err)
	}
	if got, err := cl.Op(context.Background(), "operations", opOne); err != nil || string(got) != "operation-one" {
		t.Fatalf("op = %q, %v", got, err)
	}
	if h, err := cl.OpHeads(context.Background()); err != nil || h.Generation != 1 || h.Heads[0] != opOne {
		t.Fatalf("heads = %+v, %v", h, err)
	}
	e.want(e.call(http.MethodGet, "/v1/vcs/objects/"+commit.String(), tok, nil), 200, "")
	other := e.Client(e.NodeGrant(t, "ws2", 1, "gh:acme/other"))
	e.want(e.call(http.MethodPut, "/v1/workspaces/ws2/claim", e.operator(), map[string]any{"epoch": 1, "owner": "o1", "repo": "gh:acme/other"}), 200, "")
	if has, err := other.Has(context.Background(), []string{commit.String()}); err != nil || has[0] {
		t.Fatalf("another repo has the inline commit: %v, %v", has, err)
	}
	if _, err := other.Op(context.Background(), "operations", opOne); err == nil {
		t.Fatal("another workspace read the op")
	}
}

func TestSmallCommitRefusesBadInputWithoutADecision(t *testing.T) {
	t.Parallel()
	e := smallEnv(t)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	tok := e.nodeGrant("ws1", 1)
	_, _, base := seedBase(t, e, tok)
	post := func(req api.CommitSmallRequest) reply {
		return e.call(http.MethodPost, "/v1/vcs/commit-small", tok, req)
	}

	c, _ := editChain(base, "x")
	bad := c.request("bad1", 1, 0, opOne)
	bad.Items[0].ID = "0000000000000000000000000000000000000001"
	e.want(post(bad), 400, "vcs_object_invalid")

	orphan := &smallChain{}
	blob := gitpack.Hash(gitpack.Blob, []byte("never stored"))
	tree := orphan.git(gitpack.Tree, treeOf("f", blob))
	orphan.git(gitpack.Commit, commitOf(tree, base, "orphan"))
	orphan.op("operations", opOne, []byte("o"))
	e.want(post(orphan.request("bad2", 1, 0, opOne)), 400, "vcs_object_invalid")

	c2, _ := editChain(base, "y")
	digest := c2.request("bad3", 1, 0, opOne)
	digest.Digest = hex.EncodeToString(bytes.Repeat([]byte{1}, 32))
	e.want(post(digest), 400, "vcs_object_invalid")
	e.want(post(c2.request("bad4", 2, 0, opOne)), 400, "vcs_small_epoch")
	e.want(post(c2.request("bad5", 1, 0, opTwo)), 400, "vcs_object_invalid")

	big := &smallChain{}
	big.git(gitpack.Blob, bytes.Repeat([]byte{'x'}, 256<<10+1))
	big.op("operations", opOne, []byte("o"))
	e.want(post(big.request("bad6", 1, 0, opOne)), 413, "vcs_object_too_large")

	upper := &smallChain{}
	upper.git(gitpack.Blob, []byte("upper\n"))
	upper.op("operations", opOne, []byte("o"))
	req := upper.request("bad7", 1, 0, opOne)
	req.Items[0].ID = strings.ToUpper(req.Items[0].ID)
	e.want(post(req), 400, "vcs_object_invalid")

	overlap := &smallChain{}
	overlap.op("operations", opOne, []byte("o"))
	overlap.items = append(overlap.items, api.CommitSmallItem{Scope: "workspace", Kind: "views", ID: opTwo, Length: 1})
	e.want(post(overlap.request("bad8", 1, 0, opOne)), 400, "vcs_object_invalid")

	twice := &smallChain{}
	twin := twice.git(gitpack.Blob, []byte("twin\n"))
	twice.git(gitpack.Tree, append(treeOf("f", twin), treeOf("f", twin)...))
	twice.op("operations", opOne, []byte("o"))
	e.want(post(twice.request("bad9", 1, 0, opOne)), 400, "vcs_object_invalid")

	for _, id := range []string{"bad1", "bad2", "bad3", "bad4", "bad5", "bad6", "bad7", "bad8", "bad9"} {
		e.want(e.call(http.MethodGet, "/v1/vcs/commit-small/"+id, tok, nil), 404, "vcs_not_found")
	}
	if h := e.call(http.MethodGet, "/v1/vcs/op-heads", tok, nil); h.status != 404 {
		t.Fatalf("op heads after refused commits = %d %v", h.status, h.body)
	}
	e.want(post(c.request("ok", 1, 0, opOne)), 200, "")
	e.want(post(c2.request("late", 1, 0, opOne)), 409, "vcs_generation_conflict")
}

func TestSmallCommitRepeatSurvivesAHigherClaim(t *testing.T) {
	t.Parallel()
	e := smallEnv(t)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	old := e.nodeGrant("ws1", 1)
	_, _, base := seedBase(t, e, old)
	c, _ := editChain(base, "one")
	req := c.request("c1", 1, 0, opOne)
	first := e.call(http.MethodPost, "/v1/vcs/commit-small", old, req)
	e.want(first, 200, "")
	e.want(e.claim("ws1", 2, repoText), 200, "")
	again := e.call(http.MethodPost, "/v1/vcs/commit-small", old, req)
	e.want(again, 200, "")
	if again.body["repeat"] != true || again.body["generation"] != first.body["generation"] {
		t.Fatalf("repeat = %v", again.body)
	}
	c2, _ := editChain(base, "two")
	e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", old, c2.request("c2", 1, 1, opOne)), 409, "vcs_claim_lost")
	e.want(e.place("ws1", 2, 1, "", repoText), 200, "")
	e.want(e.place("ws1", 2, 2, "", repoText), 200, "")
	e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", e.placeGrant("ws1", 2, 1), c2.request("c2", 2, 1, opOne)), 409, "vcs_claim_lost")
	ofNodeKey := e.mint(e.nodeOf("n1"), grant.Claims{Scope: grant.ScopeNode, WS: "ws1", Epoch: 2, Placement: 2, Repo: repoText})
	e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", ofNodeKey, c2.request("c2", 2, 1, opOne)), 409, "vcs_not_bound")
	fresh := e.nodeGrant("ws1", 2)
	out := e.call(http.MethodGet, "/v1/vcs/commit-small/c1", fresh, nil)
	e.want(out, 200, "")
	if out.body["generation"] != float64(1) {
		t.Fatalf("outcome = %v", out.body)
	}
	e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", fresh, c.request("c1", 2, 0, opOne)), 409, "vcs_small_refused")
	e.want(e.call(http.MethodGet, "/v1/vcs/commit-small/c2", fresh, nil), 404, "vcs_not_found")
}

func TestSmallCommitAndPlacementsAreOffByDefault(t *testing.T) {
	t.Parallel()
	e := newEnvLimits(t, testserver.Limits{})
	e.want(e.claim("ws1", 1, repoText), 200, "")
	e.want(e.place("ws1", 1, 1, "", repoText), http.StatusBadRequest, "vcs_node_keys_off")
	for _, route := range []struct{ method, path string }{{http.MethodPost, "/v1/node-keys"}, {http.MethodPut, "/v1/workspaces/ws1/binding"}} {
		if r := e.call(route.method, route.path, e.operator(), map[string]any{}); !routerMiss(r) {
			t.Errorf("%s = %d %s, want the route to be absent", route.path, r.status, r.code)
		}
	}
	r := e.call(http.MethodPost, "/v1/vcs/commit-small", e.nodeGrant("ws1", 1), map[string]any{})
	if r.status != http.StatusNotFound && r.status != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want the route to be absent", r.status)
	}
	e.want(e.call(http.MethodPost, "/v1/vcs/drain", e.nodeGrant("ws1", 1), nil), http.StatusNotFound, "vcs_not_found")
}

type countingMeta struct {
	meta.Store
	sm    smallstore.Store
	reads *atomic.Int64
}

func (m countingMeta) CommitSmall(ctx context.Context, c smallstore.Commit) (smallstore.Receipt, error) {
	return m.sm.CommitSmall(ctx, c)
}

func (m countingMeta) SmallOutcome(ctx context.Context, ws, id string) (smallstore.Receipt, error) {
	return m.sm.SmallOutcome(ctx, ws, id)
}

func (m countingMeta) SmallRead(ctx context.Context, repo, ws string, keys []smallstore.Key) (smallstore.View, error) {
	m.reads.Add(1)
	return m.sm.SmallRead(ctx, repo, ws, keys)
}

func (m countingMeta) SmallRepos(ctx context.Context) ([]string, error) { return m.sm.SmallRepos(ctx) }

func (m countingMeta) SmallPending(ctx context.Context, repo string, limit int) ([]smallstore.Body, error) {
	return m.sm.SmallPending(ctx, repo, limit)
}

func (m countingMeta) SmallRetire(ctx context.Context, repo string, bodies []smallstore.Ref) error {
	return m.sm.SmallRetire(ctx, repo, bodies)
}

func (m countingMeta) PruneSmallDecisions(ctx context.Context, before time.Time, limit int) (int, error) {
	return m.sm.PruneSmallDecisions(ctx, before, limit)
}

func TestSmallReadsAddOneQueryOnlyWithPendingBodies(t *testing.T) {
	t.Parallel()
	var reads atomic.Int64
	ts := testserver.Start(t, testserver.WithPostgres(""), testserver.WithSmallCommit(), testserver.WithMetaWrap(func(s meta.Store) meta.Store {
		return countingMeta{Store: s, sm: s.(smallstore.Store), reads: &reads}
	}))
	e := newEnvOn(t, func(testing.TB) *testserver.Server { return ts })
	e.want(e.claim("ws1", 1, repoText), 200, "")
	tok := e.nodeGrant("ws1", 1)
	blob, tree, base := seedBase(t, e, tok)
	cl := e.Client(tok)
	ctx := context.Background()
	missing := gitpack.Hash(gitpack.Blob, []byte("absent")).String()
	reads.Store(0)
	if has, err := cl.Has(ctx, []string{blob.String(), tree.String(), base.String(), missing}); err != nil || !has[0] || !has[1] || !has[2] || has[3] {
		t.Fatalf("has = %v, %v", has, err)
	}
	if n := reads.Load(); n != 0 {
		t.Fatalf("%d inline reads with no pending body", n)
	}
	c, commit := editChain(base, "one")
	e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", tok, c.request("c1", 1, 0, opOne)), 200, "")
	reads.Store(0)
	if has, err := cl.Has(ctx, []string{blob.String(), tree.String(), commit.String(), missing}); err != nil || !has[0] || !has[1] || !has[2] || has[3] {
		t.Fatalf("has = %v, %v", has, err)
	}
	if n := reads.Load(); n != 1 {
		t.Fatalf("%d inline reads for one batch, want 1", n)
	}
	reads.Store(0)
	e.want(e.call(http.MethodGet, "/v1/vcs/objects/"+base.String(), tok, nil), 200, "")
	if n := reads.Load(); n != 0 {
		t.Fatalf("%d inline reads for a packed object", n)
	}
}

func TestSmallCommitIsReadableFromAColdReplicaAfterTheWriterIsGone(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t, testserver.WithPostgres(""), testserver.WithSmallCommit(), testserver.WithReplicas(2))
	e := newEnvOn(t, func(testing.TB) *testserver.Server { return ts })
	e.want(e.claim("ws1", 1, repoText), 200, "")
	tok := e.nodeGrant("ws1", 1)
	_, _, base := seedBase(t, e, tok)
	c, commit := editChain(base, "one")
	e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", tok, c.request("c1", 1, 0, opOne)), 200, "")
	e.want(e.claim("ws1", 2, repoText), 200, "")
	cold := client.New(ts.Replicas[0], client.StaticGrant(e.nodeGrant("ws1", 2)), client.WithBudget(0))
	ctx := context.Background()
	if h, err := cold.OpHeads(ctx); err != nil || h.Generation != 1 || h.Heads[0] != opOne {
		t.Fatalf("heads = %+v, %v", h, err)
	}
	if got, err := cold.Op(ctx, "views", opTwo); err != nil || string(got) != "view-one" {
		t.Fatalf("view = %q, %v", got, err)
	}
	if has, err := cold.Has(ctx, []string{commit.String()}); err != nil || !has[0] {
		t.Fatalf("has = %v, %v", has, err)
	}
	if o, err := cold.Object(ctx, commit.String()); err != nil || o.Type != "commit" || !bytes.Contains(o.Data, []byte("edit one")) {
		t.Fatalf("object = %+v, %v", o, err)
	}
}

func TestSmallCommitIsReadableOnEveryWorkspaceRoute(t *testing.T) {
	t.Parallel()
	e := smallEnv(t)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	tok := e.nodeGrant("ws1", 1)
	_, _, base := seedBase(t, e, tok)
	c := &smallChain{}
	blob := c.git(gitpack.Blob, []byte("edit\n"))
	tree := c.git(gitpack.Tree, treeOf("f", blob))
	commit := c.git(gitpack.Commit, commitOf(tree, base, "edit"))
	c.op("operations", opOne, []byte("o"))
	e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", tok, c.request("c1", 1, 0, opOne)), 200, "")
	cl := e.Client(tok)
	ctx := context.Background()
	if ts, err := cl.Trees(ctx, tree.String(), 100); err != nil || len(ts.Trees) != 1 {
		t.Fatalf("trees = %+v, %v", ts, err)
	}
	if got, err := cl.Blobs(ctx, []string{blob.String()}); err != nil || string(got[0]) != "edit\n" {
		t.Fatalf("blobs = %q, %v", got, err)
	}
	var streamed string
	if err := cl.BlobStream(ctx, []string{blob.String()}, func(_ string, d []byte) error { streamed = string(d); return nil }); err != nil || streamed != "edit\n" {
		t.Fatalf("stream = %q, %v", streamed, err)
	}
	if info, err := cl.Commit(ctx, commit.String()); err != nil || info.Tree != tree.String() {
		t.Fatalf("commit = %+v, %v", info, err)
	}
	if walk, err := cl.CommitWalk(ctx, commit.String(), 10); err != nil || len(walk) != 2 {
		t.Fatalf("walk = %d commits, %v", len(walk), err)
	}
}

func TestSmallCommitTakesEmptyObjectsToAFreshRepoAndHoldsTheStoredBound(t *testing.T) {
	t.Parallel()
	e := smallEnv(t)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	tok := e.nodeGrant("ws1", 1)
	post := func(c *smallChain, id string, expect int64) reply {
		return e.call(http.MethodPost, "/v1/vcs/commit-small", tok, c.request(id, 1, expect, opOne))
	}
	edge := &smallChain{}
	edge.git(gitpack.Blob, bytes.Repeat([]byte{'x'}, smallstore.MaxBody-1))
	edge.op("operations", opOne, []byte("o"))
	e.want(post(edge, "edge", 0), 413, "vcs_object_too_large")

	c := &smallChain{}
	empty := c.git(gitpack.Blob, nil)
	tree := c.git(gitpack.Tree, nil)
	commit := c.git(gitpack.Commit, commitOf(tree, gitpack.SHA{}, "empty"))
	c.op("operations", opOne, []byte("o"))
	e.want(post(c, "fresh", 0), 200, "")
	exact := &smallChain{}
	exact.git(gitpack.Blob, bytes.Repeat([]byte{'y'}, smallstore.MaxBody-2))
	exact.op("operations", opTwo, []byte("o"))
	e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", tok, exact.request("exact", 1, 1, opTwo)), 200, "")
	cl := e.Client(tok)
	if has, err := cl.Has(context.Background(), []string{empty.String(), tree.String(), commit.String()}); err != nil || !has[0] || !has[1] || !has[2] {
		t.Fatalf("has = %v, %v", has, err)
	}
	if got, err := cl.Blobs(context.Background(), []string{empty.String()}); err != nil || len(got) != 1 || len(got[0]) != 0 {
		t.Fatalf("blobs = %q, %v", got, err)
	}
}

func TestSmallCommitEditsOfABigDirectoryStayInlineAcrossCommits(t *testing.T) {
	t.Parallel()
	e := smallEnv(t)
	e.want(e.claim("ws1", 1, repoText), 200, "")
	tok := e.nodeGrant("ws1", 1)
	var objs []client.Object
	var entries []byte
	for i := range 2000 {
		data := []byte(fmt.Sprintf("file %d\n", i))
		sha := gitpack.Hash(gitpack.Blob, data)
		objs = append(objs, client.Object{Type: "blob", Data: data})
		entries = append(entries, treeOf(fmt.Sprintf("f%04d", i), sha)...)
	}
	tree := gitpack.Hash(gitpack.Tree, entries)
	cm := commitOf(tree, gitpack.SHA{}, "big")
	base := gitpack.Hash(gitpack.Commit, cm)
	objs = append(objs, client.Object{Type: "tree", Data: entries}, client.Object{Type: "commit", Data: cm})
	if _, err := e.Client(tok).PutObjects(context.Background(), objs); err != nil {
		t.Fatal(err)
	}
	edit := func(parent gitpack.SHA, dir []byte, tag, op string) (*smallChain, []byte, gitpack.SHA) {
		c := &smallChain{}
		blob := c.git(gitpack.Blob, []byte("edit "+tag+"\n"))
		next := append(append([]byte{}, dir...), treeOf("g"+tag, blob)...)
		tr := c.git(gitpack.Tree, next)
		commit := c.git(gitpack.Commit, commitOf(tr, parent, tag))
		c.op("operations", op, []byte("operation-"+tag))
		return c, next, commit
	}
	c1, dir1, commit1 := edit(base, entries, "one", opOne)
	e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", tok, c1.request("c1", 1, 0, opOne)), 200, "")
	c2, _, commit2 := edit(commit1, dir1, "two", opTwo)
	e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", tok, c2.request("c2", 1, 1, opTwo)), 200, "")
	if has, err := e.Client(tok).Has(context.Background(), []string{commit1.String(), commit2.String()}); err != nil || !has[0] || !has[1] {
		t.Fatalf("has = %v, %v", has, err)
	}
}

func TestAnOpInTheBucketWinsOverAnInlineOpOfTheSameId(t *testing.T) {
	t.Parallel()
	var down atomic.Bool
	ts := testserver.Start(t, testserver.WithPostgres(""), testserver.WithSmallCommit(), testserver.WithFaults(testserver.Faults{
		BucketGet: func(context.Context, string) error {
			if down.Load() {
				return errors.New("bucket down")
			}
			return nil
		},
	}))
	e := newEnvOn(t, func(testing.TB) *testserver.Server { return ts })
	e.want(e.claim("ws1", 1, repoText), 200, "")
	tok := e.nodeGrant("ws1", 1)
	cl := e.Client(tok)
	ctx := context.Background()
	if err := cl.PutOp(ctx, "operations", opOne, []byte("bucket")); err != nil {
		t.Fatal(err)
	}
	c := &smallChain{}
	c.op("operations", opOne, []byte("inline"))
	e.want(e.call(http.MethodPost, "/v1/vcs/commit-small", tok, c.request("c1", 1, 0, opOne)), 200, "")
	down.Store(true)
	if got, err := cl.Op(ctx, "operations", opOne); err == nil {
		t.Fatalf("op = %q with the bucket down, want an error", got)
	}
	down.Store(false)
	for range 2 {
		if got, err := cl.Op(ctx, "operations", opOne); err != nil || string(got) != "bucket" {
			t.Fatalf("op = %q, %v", got, err)
		}
	}
}
