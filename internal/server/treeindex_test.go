package server_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/server"
	"github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/internal/testhook"
	"github.com/majorcontext/motte/internal/treeindex"
	"github.com/majorcontext/motte/testserver"
)

func keptTrees(t *testing.T, e *env) string {
	t.Helper()
	e.Settle()
	names, err := e.Bucket.List(context.Background(), "", "", 10000)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, n := range names {
		if i := strings.Index(n, "/trees/"); i >= 0 {
			out = append(out, n[i+len("/trees/"):])
		}
	}
	return strings.Join(out, " ")
}

func TestTheTreeIndexOfAMovedDefaultBranchIsKeptAndEqualsTheBulkTrees(t *testing.T) {
	eachBackend(t, func(t *testing.T, l *landEnv) {
		ctx := context.Background()
		var o objSet
		c1 := o.commit(map[string]string{"a": "1", "dir/b": "22", "dir/sub/c": "333"}, "", "one", l.root)
		c2 := o.commit(map[string]string{"a": "1", "dir/b": "22", "dir/sub/c": "3333", "z": "z"}, "", "two", c1)
		c3 := o.commit(map[string]string{"q": "feature"}, "", "feature", l.root)
		o.upload(t, l.env, l.repo)
		tree := func(c string) gitpack.SHA {
			info, err := l.reader.Commit(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			sha, _ := gitpack.ParseSHA(info.Tree)
			return sha
		}
		if _, err := l.merge.SwapRef(ctx, "main", 1, c1); err != nil {
			t.Fatal(err)
		}
		if got := keptTrees(t, l.env); !strings.Contains(got, tree(c1).String()) {
			t.Fatalf("the index of %s is not kept after a swap: %s", c1, got)
		}
		if _, err := l.land(l.merge, "main", c1, c2); err != nil {
			t.Fatal(err)
		}
		if got := keptTrees(t, l.env); !strings.Contains(got, tree(c2).String()) {
			t.Fatalf("the index of %s is not kept after a land: %s", c2, got)
		}
		b, err := l.reader.TreeIndex(ctx, tree(c2).String(), treeindex.MaxObject)
		if err != nil {
			t.Fatal(err)
		}
		ix, err := treeindex.Open(b)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ix.Trees(tree(c2), nil)
		if err != nil {
			t.Fatal(err)
		}
		bulk, err := l.reader.Trees(ctx, tree(c2).String(), 0)
		if err != nil || len(bulk.Trees) != len(got) {
			t.Fatalf("%d trees from the index, %d in bulk, %v", len(got), len(bulk.Trees), err)
		}
		if e, ok, _ := ix.Lookup([]string{"dir", "sub", "c"}); !ok || e.Size != 4 {
			t.Fatalf("dir/sub/c = %+v, %v, want size 4", e, ok)
		}

		if got := keptTrees(t, l.env); strings.Contains(got, tree(c3).String()) {
			t.Fatal("the index of a commit that no precompute names was kept before a request")
		}
		if _, err := l.reader.TreeIndex(ctx, tree(c3).String(), treeindex.MaxObject); err != nil {
			t.Fatalf("an index of a tree outside the walk refs is built on request: %v", err)
		}
		if got := keptTrees(t, l.env); !strings.Contains(got, tree(c3).String()) {
			t.Fatalf("the index built on request is not kept: %s", got)
		}
		_, err = l.reader.TreeIndex(ctx, strings.Repeat("0", 40), treeindex.MaxObject)
		refuses(t, err, client.ErrNotFound, 404)
	})
}

func repoPrefix(t *testing.T, e *env) string {
	t.Helper()
	names, err := e.Bucket.List(context.Background(), "", "", 10000)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range names {
		if strings.HasSuffix(n, ".idx") {
			return n[:strings.LastIndex(n, "/")]
		}
	}
	t.Fatal("no pack of the repository")
	return ""
}

func TestTheTreeIndexRouteRebuildsAnOversizedObjectAndServesAnIndexOverTheNameCap(t *testing.T) {
	t.Parallel()
	e := newEnvOn(t, sqliteBackend)
	l := newLandEnv(t, e)
	ctx := context.Background()
	var o objSet
	c := o.commit(map[string]string{"x": "1"}, "", "unreferenced", l.root)
	o.upload(t, e, l.repo)
	info, err := l.reader.Commit(ctx, c)
	if err != nil {
		t.Fatal(err)
	}
	tree, _ := gitpack.ParseSHA(info.Tree)
	prefix := repoPrefix(t, e)
	key := prefix + "/trees/" + tree.String() + ".1"
	head := make([]byte, treeindex.HeaderLen)
	copy(head, treeindex.Magic)
	head[4] = treeindex.Version
	binary.BigEndian.PutUint64(head[13:], treeindex.MaxObject+1)
	copy(head[21:], tree[:])
	if created, err := e.Bucket.Create(ctx, key, head); err != nil || !created {
		t.Fatalf("the object was not placed: %v, %v", created, err)
	}
	b, err := l.reader.TreeIndex(ctx, tree.String(), treeindex.MaxObject)
	if err != nil {
		t.Fatalf("an object longer than the bound is rebuilt: %v", err)
	}
	if ix, err := treeindex.Open(b); err != nil || ix.Root != tree {
		t.Fatalf("the rebuilt index = %v, %v", ix, err)
	}
	e.Settle()
	kept, err := e.Bucket.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := treeindex.Open(kept); err != nil {
		t.Fatalf("the oversized object was not replaced by a whole index: %v", err)
	}
	long := longNameIndex(t)
	if created, err := e.Bucket.Create(ctx, prefix+"/trees/"+long.root.String()+".1", long.obj); err != nil || !created {
		t.Fatalf("the long index was not placed: %v, %v", created, err)
	}
	b, err = l.reader.TreeIndex(ctx, long.root.String(), treeindex.MaxObject)
	if err != nil {
		t.Fatal(err)
	}
	ix, err := treeindex.Open(b)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ix.Trees(long.root, nil); !errors.Is(err, treeindex.ErrTooBig) {
		t.Fatalf("decoding the index of 25 MB of names = %v, want ErrTooBig", err)
	}
}

type longIndex struct {
	root gitpack.SHA
	obj  []byte
}

func longNameIndex(t *testing.T) longIndex {
	t.Helper()
	var es []treeindex.Entry
	for i := range 256 {
		es = append(es, treeindex.Entry{Name: fmt.Sprintf("%0100000d", i), Mode: 0o100644, ID: gitpack.Hash(gitpack.Blob, []byte{byte(i)})})
	}
	root := gitpack.Hash(gitpack.Tree, treeindex.TreeBytes(es))
	obj, err := treeindex.Encode(root, []treeindex.Tree{{ID: root, Entries: es}}, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	return longIndex{root, obj}
}

type gatedBucket struct {
	bucket.Store
	gate func(key string)
}

func (b gatedBucket) Get(ctx context.Context, key string) ([]byte, error) {
	b.gate(key)
	return b.Store.Get(ctx, key)
}

func (b gatedBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	b.gate(key)
	return b.Store.GetRange(ctx, key, off, n)
}

func TestATreeIndexBuildStartsWhileARequestWaitsForMemory(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	var armed atomic.Pointer[string]
	reached, open := make(chan struct{}), make(chan struct{})
	srv := server.New(server.Config{Meta: testhook.Of(ts).Meta, Verifier: testhook.Of(ts).Verifier, Bucket: gatedBucket{testhook.Of(ts).Bucket, func(key string) {
		if p := armed.Load(); p != nil && strings.Contains(key, "/trees/"+*p) && armed.CompareAndSwap(p, nil) {
			close(reached)
			<-open
		}
	}}})
	t.Cleanup(srv.Close)
	web := httptest.NewServer(srv.Handler())
	t.Cleanup(web.Close)
	ts.URL = web.URL
	e := newEnvOn(t, func(testing.TB) *testserver.Server { return ts })
	var o objSet
	files := map[string]string{"a": "alpha", "d/b": "beta"}
	o.commit(files, "", "one")
	tree := o.tree(files)
	o.upload(t, e, repoText)
	armed.Store(&tree)
	got := make(chan reply, 1)
	tok := e.readGrant(repoText)
	go func() { got <- e.call(http.MethodGet, "/v1/vcs/tree-index/"+tree, tok, nil) }()
	<-reached
	waited := server.QueueReserve(t, srv, store.MemoryBudget)
	close(open)
	if r := <-got; r.status != http.StatusOK {
		t.Errorf("a build behind a request that waits for memory: %d %q", r.status, r.code)
	}
	<-waited
}
