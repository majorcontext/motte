package store_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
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

func TestAWalkOverAGitBaseWithNoGraphReadsItsWindowsUnderANativeLayer(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	history, shas := commitObjects("w", 3000)
	pack, idx, _ := gitpack.Build(append(history[1000:], gitpack.Object{Type: gitpack.Tree}))
	sum := sha256.Sum256(pack)
	if err := w.svc.PutPackUnchecked(t.Context(), repo, hex.EncodeToString(sum[:]), idx, pack); err != nil {
		t.Fatal(err)
	}
	putNativeKey(t, w, native, history[:1000])
	reads := &markedReads{Store: w.mem, reads: map[string][2]int{}}
	svc := store.New(reads, w.meta)
	got, err := svc.CommitWalk(t.Context(), repo, shas[1999], 2000, 64<<20, nil)
	if err != nil || len(got) != 2000 {
		t.Fatalf("walk: %d commits, %v", len(got), err)
	}
	if n := reads.reads[".pack"][0]; n > 8 {
		t.Errorf("a walk of 2000 commits of a git base with no graph made %d pack reads under a native layer, want at most 8: a read ahead that each commit starts again must give way to the windows of the walk", n)
	}
	if off := svc.NativeStats().AheadOff; off != 1 {
		t.Errorf("motte_walk_read_ahead_off_total counted %d walks, want 1", off)
	}
}

func TestAWalkKeepsTheReadAheadOfANativeLayerWhoseBoundLeavesRecordsOut(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	tree := gitpack.Hash(gitpack.Tree, nil)
	objs, at := []gitpack.Object{{Type: gitpack.Tree}}, gitpack.SHA{}
	for i := range 600 {
		body := fmt.Sprintf("tree %s\n", tree)
		if i > 0 {
			body += fmt.Sprintf("parent %s\n", at)
		}
		o := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "%scommitter a <a@x> %d +0000\n\n%d\n", body, i, i)}
		for h := sha256.Sum256(o.Data); len(o.Data) < 16<<10; h = sha256.Sum256(h[:]) {
			o.Data = hex.AppendEncode(o.Data, h[:])
		}
		objs, at = append(objs, o), gitpack.Hash(o.Type, o.Data)
	}
	putNativeKey(t, w, native, objs)
	svc := store.New(w.mem, w.meta)
	if got, err := svc.CommitWalk(t.Context(), repo, at, 600, 64<<20, nil); err != nil || len(got) != 600 {
		t.Fatalf("walk: %d commits, %v", len(got), err)
	}
	if skipped, off := svc.NativeStats().AheadSkipped, svc.NativeStats().AheadOff; skipped == 0 || off != 0 {
		t.Errorf("the read ahead left %d records out and stopped in %d walks, want some left out and no stop: a native layer has no windows to fall back on", skipped, off)
	}
}
