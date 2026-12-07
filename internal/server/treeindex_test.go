package server_test

import (
	"context"
	"strings"
	"testing"

	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/treeindex"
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
		if _, err := l.merge.SwapRef(ctx, "main", 1, c1); err != nil {
			t.Fatal(err)
		}
		if _, err := l.land(l.merge, "main", c1, c2); err != nil {
			t.Fatal(err)
		}
		tree := func(c string) gitpack.SHA {
			info, err := l.reader.Commit(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			sha, _ := gitpack.ParseSHA(info.Tree)
			return sha
		}
		for _, c := range []string{c1, c2} {
			if got := keptTrees(t, l.env); !strings.Contains(got, tree(c).String()) {
				t.Fatalf("the index of %s is not kept: %s", c, got)
			}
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
