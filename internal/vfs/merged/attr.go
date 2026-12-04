package merged

import (
	"context"
	"errors"
	"syscall"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

// attr reads the attributes of an object. The caller may hold mu: it reads the store and no base tree.
func (f *FS) attr(n *node) (Attr, error) {
	if u := n.unode.Load(); u != 0 {
		a, err := f.st.GetAttr(u)
		if err != nil {
			return Attr{}, errno(err)
		}
		out := Attr{Kind: n.kind, Mode: a.Mode & 0o7777, Size: a.Size, Atime: a.Atime, Mtime: a.Mtime, UID: f.uid, GID: f.gid, Unode: u}
		switch n.kind {
		case KindDir:
			out.Size = 4096
		case KindSymlink:
			out.Size = int64(len(a.Target))
		}
		if out.Atime == 0 {
			out.Atime = f.mtime
		}
		if out.Mtime == 0 {
			out.Mtime = f.mtime
		}
		return out, nil
	}
	out := Attr{Kind: n.kind, Mode: lowerMode(n.base), Size: n.base.Size(), Atime: f.mtime, Mtime: f.mtime, UID: f.uid, GID: f.gid}
	if n.kind == KindDir {
		out.Size = 4096
	}
	return out, nil
}

// Lookup finds a name of a directory and makes a handle for it.
func (f *FS) Lookup(ctx context.Context, d Handle, name string) (Entry, error) {
	dir, err := f.dirNode(d)
	if err != nil {
		return Entry{}, err
	}
	if err := checkName(name); err != nil {
		return Entry{}, err
	}
	s := &slot{dir: dir, name: name}
	var out Entry
	err = f.locked(ctx, []*slot{s}, func() error {
		if !s.fd.exists() {
			return syscall.ENOENT
		}
		n, err := f.objFor(dir, name, s.fd)
		if err != nil {
			return err
		}
		if out.Attr, err = f.attr(n); err != nil {
			f.release(n)
			return err
		}
		out.Handle = f.alloc(n)
		return nil
	})
	return out, err
}

func (f *FS) GetAttr(ctx context.Context, h Handle) (Attr, error) {
	n, err := f.node(h)
	if err != nil {
		return Attr{}, err
	}
	return f.attr(n)
}

// SetAttr changes the mode, the size and the times of a node. A size change copies a base file up in the same
// operation as the change.
func (f *FS) SetAttr(ctx context.Context, h Handle, a SetAttr) (Attr, error) {
	n, err := f.node(h)
	if err != nil {
		return Attr{}, err
	}
	if a.Size != nil {
		if err := f.checkSize(n, *a.Size); err != nil {
			return Attr{}, err
		}
		if cur, err := f.attr(n); err != nil {
			return Attr{}, err
		} else if cur.Size != *a.Size {
			if err := f.warm(ctx, n); err != nil {
				return Attr{}, err
			}
		}
	}
	if a.Mode == nil && a.Size == nil && a.Atime == nil && a.Mtime == nil {
		return f.attr(n)
	}
	var mode *uint32
	if a.Mode != nil {
		m := *a.Mode & 0o7777
		mode = &m
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.promote(n); err != nil {
		return Attr{}, err
	}
	if err := f.st.SetAttr(n.unode.Load(), upperstore.AttrUpdate{Mode: mode, Size: a.Size, Atime: a.Atime, Mtime: a.Mtime}); err != nil {
		return Attr{}, errno(err)
	}
	return f.attr(n)
}

func (f *FS) checkSize(n *node, size int64) error {
	switch {
	case n.kind == KindDir:
		return syscall.EISDIR
	case n.kind != KindFile:
		return syscall.EINVAL
	case size < 0:
		return syscall.EINVAL
	case size > MaxFileSize:
		return syscall.EFBIG
	}
	return nil
}

// ReadDir lists a merged directory: its upper entries, then the base entries that no upper entry or whiteout
// names. Each entry has a handle, as a lookup makes it.
func (f *FS) ReadDir(ctx context.Context, h Handle) ([]DirEntry, error) {
	n, err := f.dirNode(h)
	if err != nil {
		return nil, err
	}
	var names []string
	named := map[string]bool{}
	if u := n.unode.Load(); u != 0 {
		es, err := f.st.ReadDir(u)
		if err != nil {
			return nil, errno(err)
		}
		for _, e := range es {
			named[e.Name] = true
			if !e.Whiteout {
				names = append(names, e.Name)
			}
		}
	}
	if n.merges() {
		kids, err := f.v.BaseChildren(ctx, n.base)
		if err != nil {
			return nil, errno(err)
		}
		for _, k := range kids {
			if name := k.Path()[lastSlash(k.Path())+1:]; !named[name] {
				names = append(names, name)
			}
		}
	}
	out := make([]DirEntry, 0, len(names))
	for _, name := range names {
		e, err := f.Lookup(ctx, h, name)
		if errors.Is(err, syscall.ENOENT) {
			continue
		}
		if err != nil {
			return nil, err
		}
		out = append(out, DirEntry{Name: name, Entry: e})
	}
	return out, nil
}

// ReadLink returns the target of a symlink.
func (f *FS) ReadLink(ctx context.Context, h Handle) (string, error) {
	n, err := f.node(h)
	if err != nil {
		return "", err
	}
	if n.kind != KindSymlink {
		return "", syscall.EINVAL
	}
	if u := n.unode.Load(); u != 0 {
		a, err := f.st.GetAttr(u)
		return a.Target, errno(err)
	}
	if t := n.target.Load(); t != nil {
		return *t, nil
	}
	b, err := f.v.BaseReadLink(ctx, n.base)
	if err != nil {
		return "", errno(err)
	}
	s := string(b)
	n.target.Store(&s)
	return s, nil
}

// ErrNoAttr is the answer for an extended attribute that a node lacks.
var ErrNoAttr error = syscall.ENODATA

func (f *FS) GetXattr(ctx context.Context, h Handle, name string) ([]byte, error) {
	n, err := f.node(h)
	if err != nil {
		return nil, err
	}
	u := n.unode.Load()
	if u == 0 {
		return nil, ErrNoAttr
	}
	v, found, err := f.st.GetXattr(u, name)
	switch {
	case err != nil:
		return nil, errno(err)
	case !found:
		return nil, ErrNoAttr
	}
	return v, nil
}

func (f *FS) SetXattr(ctx context.Context, h Handle, name string, value []byte) error {
	n, err := f.node(h)
	if err != nil {
		return err
	}
	if name == "" || len(name) > maxName || len(value) > 1<<20 {
		return syscall.ERANGE
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.promote(n); err != nil {
		return err
	}
	return errno(f.st.SetXattr(n.unode.Load(), name, value))
}
