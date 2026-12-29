package lower

import (
	"context"
	"strings"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/upperdir"
)

// upperBase serves one base tree to upperdir.Scan, reading trees through the cache.
type upperBase struct {
	c    *store.Cache
	root gitpack.SHA
}

// UpperBase returns the base tree of a mount for upperdir.Scan. A submodule is a directory with no entries, and an
// entry that the mount leaves out is Hidden.
func UpperBase(c *store.Cache, root gitpack.SHA) upperdir.BaseTree {
	return upperBase{c: c, root: root}
}

// dirTree finds the tree of the directory p, or nil when p is not a directory of the base.
func (b upperBase) dirTree(ctx context.Context, p string) (*store.Tree, error) {
	t, err := b.c.Tree(ctx, b.root)
	if p == "" || err != nil {
		return t, err
	}
	for _, name := range strings.Split(p, "/") {
		e, ok := t.Lookup(name)
		if !ok || !e.IsDir() {
			return nil, nil
		}
		if t, err = b.c.Tree(ctx, e.SHA); err != nil {
			return nil, err
		}
	}
	return t, nil
}

func baseEntry(e store.Entry) upperdir.BaseEntry {
	return upperdir.BaseEntry{Name: e.Name, Dir: e.IsDir() || e.IsGitlink(), Symlink: e.IsSymlink(), Exec: e.IsExec()}
}

func (b upperBase) Lookup(ctx context.Context, p string) (upperdir.BaseEntry, bool, error) {
	par, name := split(p)
	t, err := b.dirTree(ctx, par)
	if t == nil || err != nil {
		return upperdir.BaseEntry{}, false, err
	}
	i, ok := t.Index(name)
	if !ok {
		return upperdir.BaseEntry{}, false, nil
	}
	e := baseEntry(t.Entries[i])
	e.Hidden = t.Control(i)
	return e, true, nil
}

func (b upperBase) List(ctx context.Context, dir string) ([]upperdir.BaseEntry, error) {
	t, err := b.dirTree(ctx, dir)
	if t == nil || err != nil {
		return nil, err
	}
	out := make([]upperdir.BaseEntry, 0, len(t.Entries))
	for i, e := range t.Entries {
		if !t.Control(i) {
			out = append(out, baseEntry(e))
		}
	}
	return out, nil
}

// DirtyFromUpper converts the entries of upperdir.Scan to the entries of the dirty op.
func DirtyFromUpper(es []upperdir.Entry) []ctl.DirtyEntry {
	out := make([]ctl.DirtyEntry, len(es))
	for i, e := range es {
		out[i] = ctl.DirtyEntry{Path: e.Path, Kind: e.Kind, Exec: e.Exec, Opaque: e.Opaque, Ctime: e.Ctime}
	}
	return out
}
