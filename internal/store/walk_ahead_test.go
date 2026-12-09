package store_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

type npackReads struct {
	bucket.Store
	n atomic.Int64
}

func (b *npackReads) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.HasSuffix(key, ".npack") {
		b.n.Add(1)
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func mergedBranches(n int) (objs []gitpack.Object, tip gitpack.SHA) {
	tree := gitpack.Hash(gitpack.Tree, nil)
	add := func(body string) gitpack.SHA {
		o := gitpack.Object{Type: gitpack.Commit, Data: []byte(body)}
		objs = append(objs, o)
		return gitpack.Hash(o.Type, o.Data)
	}
	base := add(fmt.Sprintf("tree %s\ncommitter a <a@x> 1 +0000\n\nbase\n", tree))
	var tips []gitpack.SHA
	for _, side := range []string{"a", "b"} {
		at := base
		for i := range n {
			at = add(fmt.Sprintf("tree %s\nparent %s\ncommitter a <a@x> %d +0000\n\n%s%d %s\n", tree, at, i+2, side, i, strings.Repeat("x", 300)))
		}
		tips = append(tips, at)
	}
	tip = add(fmt.Sprintf("tree %s\nparent %s\nparent %s\ncommitter a <a@x> 9999 +0000\n\nmerge\n", tree, tips[0], tips[1]))
	return append(objs, gitpack.Object{Type: gitpack.Tree}), tip
}

func TestAWalkOverAlternatingBranchesReadsAheadOncePerBatch(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	objs, tip := mergedBranches(400)
	native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	if _, err := native.PutObjects(t.Context(), repo, objs); err != nil {
		t.Fatal(err)
	}
	reads := &npackReads{Store: w.mem}
	got, err := store.New(reads, w.meta).CommitWalk(t.Context(), repo, tip, 800, 4<<20, nil)
	if err != nil || len(got) != 800 {
		t.Fatalf("walk: %d commits, %v", len(got), err)
	}
	if n := reads.n.Load(); n > 8 {
		t.Errorf("a walk of 800 commits over two alternating branches made %d reads of the native file: the read ahead must plan the next commits that the walk pops, not one batch for each step", n)
	}
}
