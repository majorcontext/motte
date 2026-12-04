package lower

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
)

type countingTrees struct {
	store.Store
	loads atomic.Int32
	trees map[gitpack.SHA]*store.Tree
}

func (c *countingTrees) TreeBulk(_ context.Context, sha gitpack.SHA, _ int) ([]*store.Tree, error) {
	c.loads.Add(1)
	t, ok := c.trees[sha]
	if !ok {
		return nil, errors.New("tree unavailable")
	}
	return []*store.Tree{t}, nil
}

func dirEntry(name string, es []store.Entry) (store.Entry, *store.Tree) {
	sha := gitpack.Hash(gitpack.Tree, store.EncodeTree(es))
	return store.Entry{Name: name, Mode: 0o40000, SHA: sha}, store.NewTree(sha, es)
}

func TestListingADirectoryLoadsNoChildTree(t *testing.T) {
	t.Parallel()
	ea, ta := dirEntry("a", []store.Entry{blobEntry("x", "1")})
	eb, _ := dirEntry("b", []store.Entry{blobEntry("y", "2")})
	cs := &countingTrees{trees: map[gitpack.SHA]*store.Tree{ta.SHA: ta}}
	c := store.NewCache(cs, t.TempDir())
	root := []store.Entry{ea, eb, blobEntry("f", "3")}
	rsha := gitpack.Hash(gitpack.Tree, store.EncodeTree(root))
	putTree(c, store.NewTree(rsha, root))
	v, err := New(t.Context(), Config{Store: cs, Cache: c, Tree: rsha})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	kids, err := v.BaseChildren(t.Context(), v.BaseRoot())
	if err != nil {
		t.Fatalf("listing the root failed with the tree of b unavailable: %v", err)
	}
	if n := cs.loads.Load(); n != 0 || len(kids) != 3 {
		t.Fatalf("listing loaded %d child trees and returned %d entries, want 0 and 3", n, len(kids))
	}
	if !kids[0].Dir() || !kids[1].Dir() || kids[2].Dir() {
		t.Fatalf("kinds of the listed entries are wrong")
	}
	sub, err := v.BaseChildren(t.Context(), kids[0])
	if err != nil || len(sub) != 1 || cs.loads.Load() != 1 {
		t.Fatalf("listing a: %d entries, %v, %d loads, want 1, nil, 1", len(sub), err, cs.loads.Load())
	}
}
