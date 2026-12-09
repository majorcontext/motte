package store_test

import (
	"context"
	"fmt"
	"path"
	"sync"
	"testing"
	"testing/synctest"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

type markedReads struct {
	bucket.Store
	mu    sync.Mutex
	reads map[string][2]int
}

func (b *markedReads) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	b.mu.Lock()
	c := b.reads[path.Ext(key)]
	if store.BuildMarked(ctx) {
		c[1]++
	} else {
		c[0]++
	}
	b.reads[path.Ext(key)] = c
	b.mu.Unlock()
	return b.Store.GetRange(ctx, key, off, n)
}

func TestTheReadsOfAHistoryBuildTakeTheShareOfBuildsAndItsIndexLoadsDoNot(t *testing.T) {
	t.Parallel()
	for _, native := range []bool{false, true} {
		w, tip, _ := historyChain(t, native)
		reads := &markedReads{Store: w.mem, reads: map[string][2]int{}}
		svc := store.New(reads, w.meta, store.WithRangeCache(0))
		a, err := svc.HistoryPack(t.Context(), repo, tip, 4, nil)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; ; i++ {
			if _, ok, err := a.Pack(t.Context(), i); err != nil {
				t.Fatal(err)
			} else if !ok {
				break
			}
		}
		a.Close()
		r := reads.reads
		ok := r[".pack"][1] > 0 && r[".pack"][0] == 0 && r[".midx"][0] > 0
		if native {
			ok = r[".npack"][1] > 0 && r[".npack"][0] > 0
		}
		if !ok || r[".midx"][1]+r[".idx"][1]+r[".cg"][1] > 0 {
			t.Errorf("native %v: reads unmarked and marked by the build, by kind of file: %v", native, r)
		}
	}
}

// historyChain stores a chain of 4 commits, each with a tree of one blob, in git or native layers.
func historyChain(t *testing.T, native bool) (*world, gitpack.SHA, []gitpack.SHA) {
	w := newWorld(t)
	w.svc = store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return native }))
	var tip gitpack.SHA
	var all []gitpack.SHA
	for i := range 4 {
		b := blob(noise(uint64(i), 3000))
		bsha := gitpack.Hash(gitpack.Blob, b.Data)
		tree := gitpack.Object{Type: gitpack.Tree, Data: append([]byte("100644 f\x00"), bsha[:]...)}
		text := fmt.Sprintf("tree %s\n", gitpack.Hash(gitpack.Tree, tree.Data))
		if i > 0 {
			text += fmt.Sprintf("parent %s\n", tip)
		}
		text += fmt.Sprintf("author a <a@b> %d +0000\ncommitter a <a@b> %d +0000\n\nc%d\n", i, i, i)
		c := gitpack.Object{Type: gitpack.Commit, Data: []byte(text)}
		names, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{b, tree, c})
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, names...)
		tip = gitpack.Hash(gitpack.Commit, c.Data)
	}
	w.svc.WaitKept()
	return w, tip, all
}

type gatedBuildReads struct {
	bucket.Store
	open chan struct{}
}

func (b *gatedBuildReads) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if store.BuildMarked(ctx) && (path.Ext(key) == ".pack" || path.Ext(key) == ".npack") {
		select {
		case <-b.open:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func TestARequestDoesNotWaitOnTheReadOfAHistoryBuild(t *testing.T) {
	t.Parallel()
	for _, native := range []bool{false, true} {
		w, tip, all := historyChain(t, native)
		synctest.Test(t, func(t *testing.T) {
			gate := &gatedBuildReads{Store: w.mem, open: make(chan struct{})}
			svc := store.New(gate, w.meta, store.WithRangeCache(0))
			a, err := svc.HistoryPack(t.Context(), repo, tip, 4, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer a.Close()
			synctest.Wait()
			done := make(chan error, 1)
			go func() {
				for _, sha := range all {
					if _, _, err := svc.Get(t.Context(), repo, sha); err != nil {
						done <- err
						return
					}
				}
				done <- nil
			}()
			synctest.Wait()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			default:
				t.Errorf("native %v: a request waits on a read of a history build", native)
			}
			close(gate.open)
		})
	}
}
