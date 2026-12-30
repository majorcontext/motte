package store_test

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
)

type heldTrees struct {
	store.Store
	started, ended chan gitpack.SHA
}

func (h heldTrees) TreeBulk(ctx context.Context, sha gitpack.SHA, _ int) ([]*store.Tree, error) {
	h.started <- sha
	<-ctx.Done()
	h.ended <- sha
	return nil, ctx.Err()
}

func TestOnlyAFewTreeReadsGoOnWhenNoCallWaitsForThem(t *testing.T) {
	t.Parallel()
	const most = 4
	h := heldTrees{started: make(chan gitpack.SHA), ended: make(chan gitpack.SHA, 2*most)}
	c := store.NewCache(h, t.TempDir())
	giveUp := func(i byte) {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { _, err := c.Tree(ctx, gitpack.SHA{i}); done <- err }()
		<-h.started
		cancel()
		if err := <-done; err == nil {
			t.Error("a read that did not end gave a tree")
		}
	}
	for i := range byte(most) {
		giveUp(i)
	}
	for i := range byte(2) {
		giveUp(most + i)
		if got := <-h.ended; got != (gitpack.SHA{most + i}) {
			t.Errorf("read %d ended, want %d, the one over the limit", got[0], most+i)
		}
	}
}

type gatedTrees struct {
	store.Store
	trees []*store.Tree
	gate  chan struct{}
	reads atomic.Int64
}

func (g *gatedTrees) TreeBulk(context.Context, gitpack.SHA, int) ([]*store.Tree, error) {
	g.reads.Add(1)
	<-g.gate
	return g.trees, nil
}

func TestARunningTreeReadIsNotSharedAcrossRepositories(t *testing.T) {
	t.Parallel()
	daemon := t.TempDir()
	dirs := []string{t.TempDir(), t.TempDir()}
	synctest.Test(t, func(t *testing.T) {
		root := treeOf(t.Name(), 1)
		a := &gatedTrees{gate: make(chan struct{}), trees: []*store.Tree{root}}
		b := &gatedTrees{gate: make(chan struct{}), trees: []*store.Tree{root}}
		close(b.gate)
		caches := []*store.Cache{store.NewCache(a, dirs[0]), store.NewCache(b, dirs[1])}
		for i, repo := range []string{"a", "b"} {
			caches[i].Trees = store.TreesOf(daemon + repo)
		}
		done := make(chan struct{}, 1)
		go func() {
			if got, err := caches[0].Tree(t.Context(), root.SHA); err != nil || got != root {
				t.Errorf("first repository: Tree = %v, %v", got, err)
			}
		}()
		synctest.Wait()
		go func() {
			if got, err := caches[1].Tree(t.Context(), root.SHA); err != nil || got != root {
				t.Errorf("second repository: Tree = %v, %v", got, err)
			}
			done <- struct{}{}
		}()
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Error("the second repository waited for the first repository's tree read")
		}
		if a.reads.Load() != 1 || b.reads.Load() != 1 {
			t.Errorf("tree reads = %d, %d, want one per repository", a.reads.Load(), b.reads.Load())
		}
		close(a.gate)
		synctest.Wait()
	})
}

func TestTheNextTryTakesTheReadThatTheCacheCannotHold(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		g := &gatedTrees{gate: make(chan struct{})}
		tree := func(name string) *store.Tree {
			es := []store.Entry{{Name: name, Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, []byte(name))}}
			return store.NewTree(gitpack.Hash(gitpack.Tree, store.EncodeTree(es)), es)
		}
		for _, name := range []string{"root", "a", "b", "c"} {
			g.trees = append(g.trees, tree(name))
		}
		c := store.NewCache(g, dir)
		c.Trees = store.NewTreeCache(4)
		ctx, cancel := context.WithCancel(t.Context())
		root := g.trees[0].SHA
		go func() { _, _ = c.Tree(ctx, root) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		go func() {
			if got, err := c.Tree(t.Context(), root); err != nil || got.SHA != root {
				t.Errorf("the next try got %v, %v", got, err)
			}
		}()
		synctest.Wait()
		close(g.gate)
		synctest.Wait()
		if n := g.reads.Load(); n != 1 {
			t.Errorf("2 tries made %d reads of the tree, want 1", n)
		}
	})
}
