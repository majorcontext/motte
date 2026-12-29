package merged_test

import (
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/merged"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/upperstore"
)

func TestAnUpperStoreWithChangesOfALeftOutEntryOpensAgain(t *testing.T) {
	t.Parallel()
	mode := uint32(0o755)
	for name, c := range map[string]struct {
		change func(x *fx) error
		path   string
		body   string
	}{
		"a write": {func(x *fx) error { x.write(x.walk("d/git~1/config").Handle, 0, "new"); return nil }, "d/git~1/config", "new"},
		"a chmod": {func(x *fx) error {
			_, err := x.fs.SetAttr(x.t.Context(), x.walk("d/git~1/config").Handle, merged.SetAttr{Mode: &mode})
			return err
		}, "d/git~1/config", "old"},
		"a rename of the directory": {func(x *fx) error {
			d := x.walk("d").Handle
			return x.fs.Rename(x.t.Context(), d, "git~1", d, "x")
		}, "d/x/config", "old"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cache := store.NewCache(nil, t.TempDir())
			blob := gitpack.Hash(gitpack.Blob, []byte("old"))
			cache.Store = memStore{blobs: map[gitpack.SHA][]byte{blob: []byte("old")}}
			tree := func(e store.Entry) gitpack.SHA {
				sha := gitpack.Hash(gitpack.Tree, store.EncodeTree([]store.Entry{e}))
				cache.AddTree(store.NewTree(sha, []store.Entry{e}))
				return sha
			}
			root := tree(store.Entry{Name: "d", Mode: 0o40000, SHA: tree(store.Entry{Name: "git~1", Mode: 0o40000,
				SHA: tree(store.Entry{Name: "config", Mode: 0o100644, SHA: blob, Size: 3})})})
			open := func(layer bool) *lower.VFS {
				v, err := lower.New(t.Context(), lower.Config{Store: cache.Store, Cache: cache, Tree: root, Layer: layer})
				ok(t, err)
				t.Cleanup(v.Close)
				return v
			}
			x := newFxOn(t, open(true))
			ok(t, c.change(x))
			before := x.dirty()
			x.base = open(false)
			x.crash(upperstore.KeepAll, 0)
			if got := x.text(c.path); got != c.body {
				t.Errorf("%s = %q, want %q", c.path, got, c.body)
			}
			if got := x.dirty(); got != before {
				t.Errorf("the dirty set = %s, want %s as before", got, before)
			}
		})
	}
}
