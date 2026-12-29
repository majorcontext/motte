package store_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/internal/treeindex"
	"go.majorcontext.com/motte/internal/vfs/hist"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/testserver"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// TestHTTPStoreSpeaksTheStoreWire drives HTTPStore against the real server, so a wire change in either breaks here.
func TestHTTPStoreSpeaksTheStoreWire(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv := testserver.Start(t, testserver.WithPostgres(""))
	const repo = "gh:acme/widgets"
	cl := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)), client.WithBudget(0))
	if _, err := cl.Claim(ctx, "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo}); err != nil {
		t.Fatal(err)
	}
	tok := srv.NodeGrant(t, "w1", 1, repo)
	st := &store.HTTPStore{BaseURL: srv.URL + "/", Grant: client.StaticGrant(tok)}
	if oh, err := st.OpHeads(ctx); err != nil || oh.Generation != 0 || oh.Heads == nil || len(oh.Heads) != 0 {
		t.Fatalf("OpHeads before the first write = %+v %v, want generation 0 and no heads", oh, err)
	}
	if _, err := (&store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant(srv.NodeGrant(t, "w1", 1, "gh:other/repo"))}).Refs(ctx); !errors.Is(err, store.ErrGrantRefused) {
		t.Fatalf("Refs of a repo that the claim does not name = %v, want ErrGrantRefused", err)
	}

	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte("hello\n")}
	blobSHA := gitpack.Hash(gitpack.Blob, blob.Data)
	treeData := append([]byte("100644 a.txt\x00"), blobSHA[:]...)
	tree := gitpack.Object{Type: gitpack.Tree, Data: treeData}
	treeSHA := gitpack.Hash(gitpack.Tree, treeData)
	commit := gitpack.Object{Type: gitpack.Commit, Data: []byte(fmt.Sprintf("tree %s\nauthor a <a@x> 1700000000 +0000\ncommitter a <a@x> 1700000000 +0000\n\nm\n", treeSHA))}
	commitSHA := gitpack.Hash(gitpack.Commit, commit.Data)
	if err := st.PutObjects(ctx, []gitpack.Object{blob, tree, commit}); err != nil {
		t.Fatal(err)
	}
	gotTree, when, err := st.Commit(ctx, commitSHA)
	if err != nil || gotTree != treeSHA || when.Unix() != 1700000000 {
		t.Fatalf("Commit = %v %v %v", gotTree, when, err)
	}
	trees, err := st.TreeBulk(ctx, treeSHA, 100)
	if err != nil || len(trees) != 1 || len(trees[0].Entries) != 1 || trees[0].Entries[0].Name != "a.txt" || trees[0].Entries[0].SHA != blobSHA {
		t.Fatalf("TreeBulk = %+v %v", trees, err)
	}
	if idx, err := st.TreeIndex(ctx, treeSHA, 1<<20); err != nil || len(idx) != 1 || idx[0].SHA != treeSHA || idx[0].Entries[0] != trees[0].Entries[0] {
		t.Fatalf("TreeIndex = %+v %v, want the trees of TreeBulk", idx, err)
	}
	var long []treeindex.Entry
	for i := range 256 {
		long = append(long, treeindex.Entry{Name: fmt.Sprintf("%0100000d", i), Mode: 0o100644, ID: blobSHA})
	}
	longRoot := gitpack.Hash(gitpack.Tree, treeindex.TreeBytes(long))
	longObj, err := treeindex.Encode(longRoot, []treeindex.Tree{{ID: longRoot, Entries: long}}, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	names, err := testhook.Of(srv).Bucket.List(ctx, "", "", 1000)
	if err != nil {
		t.Fatal(err)
	}
	placed := false
	for _, n := range names {
		if strings.HasSuffix(n, ".idx") {
			if created, err := testhook.Of(srv).Bucket.Create(ctx, n[:strings.LastIndex(n, "/")]+"/trees/"+longRoot.String()+".1", longObj); err != nil || !created {
				t.Fatalf("the long index was not placed: %v, %v", created, err)
			}
			placed = true
			break
		}
	}
	if idx, err := st.TreeIndex(ctx, longRoot, 1<<20); !placed || !errors.Is(err, treeindex.ErrTooBig) || idx != nil {
		t.Fatalf("TreeIndex of 25 MB of names = %v, %v, want a refusal so that the mount reads the trees in bulk", idx, err)
	}
	if blobs, err := st.Blobs(ctx, []gitpack.SHA{blobSHA}); err != nil || string(blobs[0]) != "hello\n" {
		t.Fatalf("Blobs = %q %v", blobs, err)
	}

	ref, err := st.SwapRef(ctx, "heads/main", 0, commitSHA.String())
	if err != nil || ref.Commit != commitSHA.String() {
		t.Fatalf("SwapRef create = %+v %v", ref, err)
	}
	_, err = st.SwapRef(ctx, "heads/main", ref.Generation+9, commitSHA.String())
	if cur, ok := client.CurrentRef(err); !errors.Is(err, client.ErrGenerationConflict) || !ok || cur.Generation != ref.Generation {
		t.Fatalf("stale SwapRef = %v, want a conflict that carries the stored ref", err)
	}

	if err := st.PutOp(ctx, "operations", "abababababababab", []byte("op")); err != nil {
		t.Fatal(err)
	}
	if got, err := st.GetOp(ctx, "operations", "abababababababab"); err != nil || string(got) != "op" {
		t.Fatalf("GetOp = %q %v", got, err)
	}
	if oh, err := st.SwapOpHeads(ctx, 0, []string{"abababababababab"}); err != nil || len(oh.Heads) != 1 || oh.Generation == 0 {
		t.Fatalf("SwapOpHeads = %+v %v", oh, err)
	}
	if err := st.PutWorkspace(ctx, "abababababababab", commitSHA.String(), 1); err != nil {
		t.Fatal(err)
	}
	chunksOverTheWire(t, st)
}

// chunksOverTheWire builds the chunks of a layer on one node and reads them on another.
func chunksOverTheWire(t *testing.T, st *store.HTTPStore) {
	m := newChunkStore()
	root := m.layer(numbered("f", 45)...)
	var objs []gitpack.Object
	for _, b := range m.blobs {
		objs = append(objs, gitpack.Object{Type: gitpack.Blob, Data: b})
	}
	objs = append(objs, gitpack.Object{Type: gitpack.Tree, Data: store.EncodeTree(m.trees[root].Entries)})
	for part := range slices.Chunk(objs, 20) {
		if err := st.PutObjects(t.Context(), part); err != nil {
			t.Fatal(err)
		}
	}
	key := strings.Repeat("a", 64)
	if _, err := st.PutLayer(t.Context(), key, strings.Repeat("b", 64), root.String(), 46, 10<<20); err != nil {
		t.Fatal(err)
	}
	node := func() *store.Cache {
		c := prefetchCache(t, st, t.TempDir(), store.NewTreeCache(store.DefaultTreeEntries))
		store.ShareNewPrefetchSlots(c)
		store.OwnQuiet(c)
		if _, err := c.PrefetchTrees(t.Context(), root, 1000); err != nil {
			t.Fatal(err)
		}
		return c
	}
	if got := build(t, node(), root, key); got.State != api.LayerChunksBuild || got.Built != 1 {
		t.Fatalf("build = %+v, want 1 chunk", got)
	}
	c := node()
	if got := build(t, c, root, key); got.State != api.LayerChunksStored {
		t.Errorf("a second build = %+v, want the state stored", got)
	}
	if got, err := read(t, c, root, key); err != nil || got.Listed != 1 || got.Blobs != 45 {
		t.Errorf("read = %+v, %v, want the 45 contents of 1 chunk", got, err)
	}
}

type countedCalls struct{ n atomic.Int64 }

func (c *countedCalls) RoundTrip(r *http.Request) (*http.Response, error) {
	c.n.Add(1)
	return http.DefaultTransport.RoundTrip(r)
}

// TestARefWriteOfARepoWithAHomeElsewhereIsRefusedOnce: the server does not know the home, and the refusal is no lost compare, so nothing may send it again.
func TestARefWriteOfARepoWithAHomeElsewhereIsRefusedOnce(t *testing.T) {
	t.Parallel()
	db, err := sqlite.Open(t.Context(), sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	srv := testserver.Start(t, testserver.WithMeta(db))
	op := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)), client.WithBudget(0))
	path := "repo_" + strings.Repeat("a", 26)
	if err := db.CreateRepo(t.Context(), meta.Repo{Path: path, Name: "n", Owner: "o", Home: "unknown"}, "native:"+path, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := op.Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: "native:" + path}); err != nil {
		t.Fatal(err)
	}
	calls := &countedCalls{}
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant(srv.NodeGrant(t, "w1", 1, "native:"+path)), Client: &http.Client{Transport: calls}}
	for name, fn := range map[string]func() error{
		"create": func() error { _, err := st.SwapRef(t.Context(), "main", 0, strings.Repeat("1", 40)); return err },
		"swap":   func() error { _, err := st.SwapRef(t.Context(), "main", 1, strings.Repeat("1", 40)); return err },
		"delete": func() error { return st.DeleteRef(t.Context(), "main", 1) },
	} {
		before := calls.n.Load()
		err := fn()
		if !errors.Is(err, client.ErrHomeElsewhere) || errors.Is(err, client.ErrGenerationConflict) {
			t.Errorf("%s = %v, want ErrHomeElsewhere", name, err)
		}
		if n := calls.n.Load() - before; n != 1 {
			t.Errorf("%s made %d calls, want 1", name, n)
		}
	}
}

// TestHTTPStoreBlobTransfersIgnoreTheTimeoutOfTheClient: a transfer of a large blob takes as long as its size, so a
// timeout of the HTTP client that fails every other call must not cut it.
func TestHTTPStoreBlobTransfersIgnoreTheTimeoutOfTheClient(t *testing.T) {
	t.Parallel()
	srv := testserver.Start(t)
	const repo = "gh:acme/widgets"
	if _, err := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)), client.WithBudget(0)).Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo}); err != nil {
		t.Fatal(err)
	}
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant(srv.NodeGrant(t, "w1", 1, repo)), Client: &http.Client{Timeout: 1}}
	if _, err := st.Refs(t.Context()); err == nil {
		t.Fatal("a call with a timeout of 1 ns succeeded")
	}
	blob := bytes.Repeat([]byte("x"), gitpack.MaxObjectBytes+1)
	if err := st.PutBlob(t.Context(), gitpack.Hash(gitpack.Blob, blob), int64(len(blob)), bytes.NewReader(blob)); err != nil {
		t.Errorf("PutBlob with a client timeout: %v", err)
	}
}

// TestHTTPStoreFailsACallWhoseGrantFails: a grant that cannot be minted fails the call and sends no request, so
// the store never sees an empty bearer token.
func TestHTTPStoreFailsACallWhoseGrantFails(t *testing.T) {
	t.Parallel()
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer srv.Close()
	boom := errors.New("mint failed")
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: func(context.Context) (string, error) { return "", boom }}
	if _, err := st.Refs(t.Context()); !errors.Is(err, boom) || calls.Load() != 0 {
		t.Errorf("Refs = %v after %d requests, want the mint error and none", err, calls.Load())
	}
}

// TestHTTPStoreSpanRecordsTheStatusAndBytes: a call that succeeds records the real status, not zero, and the bytes of
// the answer.
func TestHTTPStoreSpanRecordsTheStatusAndBytes(t *testing.T) {
	t.Parallel()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"refs":[]}`))
	}))
	defer srv.Close()
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant("g"), Tel: tel.Telemetry{Tracer: tp.Tracer("test")}}
	if _, err := st.Refs(t.Context()); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, s := range rec.Ended() {
		for _, a := range s.Attributes() {
			got[string(a.Key)] = a.Value.AsInt64()
		}
	}
	if got["http.response.status_code"] != http.StatusCreated || got["bytes_in"] != 11 {
		t.Errorf("span attributes %v, want status 201 and 11 bytes in", got)
	}
}

// TestHTTPStoreReadsAServiceWithoutTheCommitWalkRouteAsUnsupported: an older service answers 404 "Not Found" or 405 to
// the route, which must not look like a missing commit, or a fresh init would fail against it.
func TestHTTPStoreReadsAServiceWithoutTheCommitWalkRouteAsUnsupported(t *testing.T) {
	t.Parallel()
	for name, h := range map[string]http.HandlerFunc{
		"404 Not Found": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"code":"vcs_not_found","message":"Not Found"}}`))
		},
		"405": func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "no", http.StatusMethodNotAllowed) },
	} {
		srv := httptest.NewServer(h)
		st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant("g")}
		_, err := st.CommitWalk(t.Context(), gitpack.Hash(gitpack.Commit, []byte("c")), 10)
		srv.Close()
		if !errors.Is(err, store.ErrNoCommitWalk) {
			t.Errorf("%s: CommitWalk = %v, want ErrNoCommitWalk", name, err)
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"code":"vcs_not_found","message":"object not found"}}`))
	}))
	defer srv.Close()
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant("g")}
	if _, err := st.CommitWalk(t.Context(), gitpack.Hash(gitpack.Commit, []byte("c")), 10); errors.Is(err, store.ErrNoCommitWalk) || err == nil {
		t.Errorf("a missing start commit answered %v, want a not found error that is not ErrNoCommitWalk", err)
	}
}

func TestHTTPStoreTreeIndexSpanNamesTheOutcome(t *testing.T) {
	t.Parallel()
	blob := gitpack.Hash(gitpack.Blob, []byte("x"))
	es := []treeindex.Entry{{Name: "a", Mode: 0o100644, ID: blob, Size: 1}, {Name: "b", Mode: 0o100644, ID: blob, Size: 1}}
	root := gitpack.Hash(gitpack.Tree, treeindex.TreeBytes(es))
	obj, err := treeindex.Encode(root, []treeindex.Tree{{ID: root, Entries: es}}, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct {
		h    http.HandlerFunc
		max  int
		want string
	}{
		"index":    {func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(obj) }, 10, "index"},
		"too many": {func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(obj) }, 1, "fallback_too_big"},
		"absent":   {func(w http.ResponseWriter, _ *http.Request) { http.NotFound(w, nil) }, 10, "fallback_absent"},
		"no route": {func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusMethodNotAllowed) }, 10, "fallback_absent"},
		"invalid":  {func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("not an index")) }, 10, "fallback_invalid"},
		"error":    {func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) }, 10, "fallback_error"},
	} {
		rec := tracetest.NewSpanRecorder()
		tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
		srv := httptest.NewServer(c.h)
		st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant("g"), Tel: tel.Telemetry{Tracer: tp.Tracer("test")}}
		_, _ = st.TreeIndex(t.Context(), root, c.max)
		srv.Close()
		got := map[string]string{}
		for _, s := range rec.Ended() {
			if s.Name() == "vcs.client.tree_index" {
				for _, a := range s.Attributes() {
					got[string(a.Key)] = a.Value.Emit()
				}
			}
		}
		if (c.want != "index") != (len(rec.Ended()[0].Events()) == 1) {
			t.Errorf("%s: %d events, want the exception event exactly for a fallback", name, len(rec.Ended()[0].Events()))
		}
		if got["outcome"] != c.want {
			t.Errorf("%s: outcome %q, want %q (attributes %v)", name, got["outcome"], c.want, got)
		}
		if name == "index" && (got["bytes"] != fmt.Sprint(len(obj)) || got["entries"] != "2") {
			t.Errorf("index: bytes %s and entries %s, want %d and 2", got["bytes"], got["entries"], len(obj))
		}
	}
}

// TestHTTPStoreReadsAHistoryPackAndMapsTheAnswersOfAnOlderOrBusyService: the window and the packs of the answer reach the
// caller in order, a service without the route is unsupported and not a missing commit, and a busy service is busy.
func TestHTTPStoreReadsAHistoryPackAndMapsTheAnswersOfAnOlderOrBusyService(t *testing.T) {
	t.Parallel()
	body := []byte("history blob")
	pack, _, _ := gitpack.Build([]gitpack.Object{{Type: gitpack.Blob, Data: body}})
	commit := gitpack.Hash(gitpack.Commit, []byte("c"))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Query().Get("n") == "7":
			w.Header().Set("Content-Type", api.HistoryPackType)
			win, _ := json.Marshal(api.HistoryWindow{V: 1, Commits: []string{commit.String()}, SinceFound: true, Complete: true})
			_ = api.WriteHistoryFrame(w, api.FrameHistoryWindow, win)
			_ = api.WriteHistoryFrame(w, api.FrameHistoryPack, pack)
			_ = api.WriteEndFrame(w)
		case r.URL.Query().Get("n") == "8":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"code":"vcs_busy","message":"busy"}}`))
		case r.URL.Query().Get("n") == "9":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"code":"vcs_not_found","message":"commit not found"}}`))
		default:
			http.Error(w, "no", http.StatusMethodNotAllowed)
		}
	}))
	defer srv.Close()
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant("g")}
	got, err := st.HistoryPack(t.Context(), commit, 7, nil, 1<<20)
	if err != nil || len(got.Window) != 1 || got.Window[0] != commit || !got.Complete || len(got.Packs) != 1 || !bytes.Equal(got.Packs[0], pack) {
		t.Fatalf("HistoryPack = %+v, %v", got, err)
	}
	if _, err := st.HistoryPack(t.Context(), commit, 8, nil, 1<<20); !errors.Is(err, hist.ErrBusy) {
		t.Errorf("a busy service answered %v, want ErrBusy", err)
	}
	var logs bytes.Buffer
	st.Tel.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	if _, err := st.HistoryPack(t.Context(), commit, 100, nil, 1<<20); !errors.Is(err, hist.ErrUnsupported) || logs.Len() != 0 {
		t.Errorf("a service without the route answered %v and logged %q, want ErrUnsupported and no log", err, logs.String())
	}
	if _, err := st.HistoryPack(t.Context(), commit, 7, nil, int64(len(pack)-1)); !errors.Is(err, hist.ErrFull) {
		t.Errorf("an answer over the limit gave %v, want ErrFull", err)
	}
	if _, err := st.HistoryPack(t.Context(), commit, 9, nil, 1<<20); err == nil || errors.Is(err, hist.ErrUnsupported) {
		t.Errorf("a missing commit answered %v, want an error that is not ErrUnsupported", err)
	}
}
