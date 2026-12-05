//go:build linux

package lower

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
)

type noCommitStore struct{ store.Store }

func (noCommitStore) Commit(context.Context, gitpack.SHA) (gitpack.SHA, time.Time, error) {
	return gitpack.SHA{}, time.Time{}, errors.New("a tree mount read a commit")
}

func TestTreeMountNeedsNoCommitAndNoUpperDirectory(t *testing.T) {
	t.Parallel()
	c := store.NewCache(nil, t.TempDir())
	es := []store.Entry{blobEntry("a", "1")}
	root := gitpack.Hash(gitpack.Tree, store.EncodeTree(es))
	putTree(c, store.NewTree(root, es))
	if _, err := New(t.Context(), Config{Cache: c, Base: root, Tree: root}); err == nil {
		t.Error("a config with a commit and a tree opened")
	}
	v, err := New(t.Context(), Config{Store: noCommitStore{}, Cache: c, Tree: root})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	if got, errno := v.resolve(t.Context(), "a"); errno != 0 || got.be.SHA != es[0].SHA {
		t.Errorf("resolve a = %+v, %v", got.be, errno)
	}
	if errno := (&Node{v: v}).Statfs(t.Context(), &fuse.StatfsOut{}); errno != 0 {
		t.Errorf("statfs answered %v", errno)
	}
	_, e1 := v.Token(nil)
	_, _, e2 := v.Dirty(t.Context(), nil)
	_, _, e3 := v.Changes(t.Context())
	if !errors.Is(e1, ErrNoUpper) || !errors.Is(e2, ErrNoUpper) || !errors.Is(e3, ErrNoUpper) {
		t.Errorf("token, dirty and changes answered %v, %v, %v, want ErrNoUpper", e1, e2, e3)
	}
}
