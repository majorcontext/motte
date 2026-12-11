package merged

import (
	"context"
	"errors"
	"io/fs"
	"syscall"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/upperstore"
)

// attr reads the attributes of an object. The caller may hold mu: it reads the store and no base tree.
func (f *FS) attr(n *node) (Attr, error) {
	if u := n.unode.Load(); u != 0 {
		a, err := f.st.GetAttr(u)
		if err != nil {
			return Attr{}, errno(err)
		}
		return f.upperAttr(n.kind, a), nil
	}
	return f.lowerAttr(n.kind, n.base), nil
}

// upperAttr is the attribute of a node that has a unode. A time that the store never recorded is the time of
// the base commit.
func (f *FS) upperAttr(kind Kind, a upperstore.Attr) Attr {
	out := Attr{Kind: kind, Mode: a.Mode & 0o7777, Size: a.Size, Atime: a.Atime, Mtime: a.Mtime, Ctime: a.Ctime,
		UID: f.uid, GID: f.gid, Unode: a.Unode, FileID: a.FileID}
	switch kind {
	case KindDir:
		out.Size = 4096
	case KindSymlink:
		out.Size = int64(len(a.Target))
	}
	for _, t := range []struct {
		v   *int64
		set bool
	}{{&out.Atime, a.AtimeSet}, {&out.Mtime, a.MtimeSet}, {&out.Ctime, a.CtimeSet}} {
		if !t.set {
			*t.v = f.mtime
		}
	}
	if out.FileID == 0 {
		out.FileID = upperID(a.Unode)
	}
	return out
}

func (f *FS) lowerAttr(kind Kind, b lower.BaseNode) Attr {
	out := Attr{Kind: kind, Mode: lowerMode(b), Size: b.Size(), Atime: f.mtime, Mtime: f.mtime, Ctime: f.mtime,
		UID: f.uid, GID: f.gid, FileID: lowerID(b.Path())}
	if kind == KindDir {
		out.Size = 4096
	}
	return out
}

// Lookup finds a name of a directory and makes a handle for it.
func (f *FS) Lookup(ctx context.Context, d Handle, name string) (_ Entry, err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpLookup)
	defer func() { op.End(err, 0) }()
	dir, err := f.dirNode(d)
	if err != nil {
		return Entry{}, err
	}
	if err := checkName(name); err != nil {
		return Entry{}, err
	}
	s := &slot{dir: dir, name: name}
	var out Entry
	err = f.locked(ctx, false, []*slot{s}, func() error {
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

func (f *FS) GetAttr(ctx context.Context, h Handle) (_ Attr, err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpGetattr)
	defer func() { op.End(err, 0) }()
	n, err := f.node(h)
	if err != nil {
		return Attr{}, err
	}
	return f.attr(n)
}

// SetAttr changes the mode, the size and the times of a node. A size change copies a base file up in the same
// operation as the change.
func (f *FS) SetAttr(ctx context.Context, h Handle, a SetAttr) (_ Attr, err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpSetattr)
	defer func() { op.End(err, 0) }()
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
	defer f.mutating()()
	f.mu.Lock()
	defer f.mu.Unlock()
	err = f.promoted([]*node{n}, func(tx *upperstore.Tx, ref func(*node) uint64) error {
		return tx.SetAttr(ref(n), upperstore.AttrUpdate{Mode: mode, Size: a.Size, Atime: a.Atime, Mtime: a.Mtime})
	})
	if err != nil {
		return Attr{}, err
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
// names. An entry carries the attributes and the file ID of its node, and no handle. The upper entries and their
// attributes come from one sequence of the store: a few passes run beside the other calls, and the last holds
// every call that changes the view off.
func (f *FS) ReadDir(ctx context.Context, h Handle) ([]DirEntry, error) {
	out, _, err := f.ReadDirSeq(ctx, h)
	return out, err
}

// ReadDirSeq is ReadDir and the sequence of the store that the entries match. The sequence and the unode that picks
// the listing are read under mu, which a promotion holds from its commit to its record of the unode, so one
// sequence names one listing. The entries come after, so a change after the sequence shows in a later one.
func (f *FS) ReadDirSeq(ctx context.Context, h Handle) (_ []DirEntry, _ uint64, err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpReaddir)
	defer func() { op.End(err, 0) }()
	n, err := f.dirNode(h)
	if err != nil {
		return nil, 0, err
	}
	var out []DirEntry
	var seq uint64
	named := map[string]bool{}
	for i := 0; i <= optimisticAttempts; i++ {
		last := i == optimisticAttempts
		if last {
			f.gate.Lock()
		}
		var done bool
		out, named, seq, done, err = f.upperListing(n, last)
		if last {
			f.gate.Unlock()
		}
		if err != nil {
			return nil, 0, err
		}
		if done {
			break
		}
	}
	if n.merges() {
		kids, err := f.v.BaseChildren(ctx, n.base)
		if err != nil {
			return nil, 0, errnoIn(ctx, err)
		}
		for _, k := range kids {
			if name := k.Path()[lastSlash(k.Path())+1:]; !named[name] {
				out = append(out, DirEntry{Name: name, Attr: f.lowerAttr(kindOf(k), k)})
			}
		}
	}
	return out, seq, nil
}

// upperListing reads the upper entries of n and their attributes. It reports false when a node left between the
// two reads or the store moved on, and the caller reads again. The pass that holds the view still always ends.
func (f *FS) upperListing(n *node, last bool) ([]DirEntry, map[string]bool, uint64, bool, error) {
	var out []DirEntry
	named := map[string]bool{}
	f.at(PointListing)
	f.mu.Lock()
	seq, u := f.st.Seq(), n.unode.Load()
	f.mu.Unlock()
	if u == 0 {
		return out, named, seq, true, nil
	}
	es, err := f.st.ReadDir(u)
	if err != nil {
		return nil, nil, 0, false, errno(err)
	}
	f.at(PointRead)
	for _, e := range es {
		named[e.Name] = true
		if e.Whiteout {
			continue
		}
		a, err := f.st.GetAttr(e.Unode)
		if errors.Is(err, fs.ErrNotExist) && !last {
			return nil, nil, 0, false, nil
		}
		if err != nil {
			return nil, nil, 0, false, errno(err)
		}
		out = append(out, DirEntry{Name: e.Name, Attr: f.upperAttr(fromStore(e.Kind), a)})
	}
	return out, named, seq, last || f.st.Seq() == seq, nil
}

// Parent is the file ID of the directory that holds the node of h now. It is 0 for a node that a remove or a
// replacing rename detached, and for the root.
func (f *FS) Parent(h Handle) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.handles[h]
	switch {
	case n == nil:
		return 0, syscall.ESTALE
	case n.parent == nil:
		return 0, nil
	}
	f.at(PointParent)
	a, err := f.attr(n.parent)
	return a.FileID, err
}

// ReadLink returns the target of a symlink.
func (f *FS) ReadLink(ctx context.Context, h Handle) (_ string, err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpReadlink)
	defer func() { op.End(err, 0) }()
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
		return "", errnoIn(ctx, err)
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
	defer f.mutating()()
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.promoted([]*node{n}, func(tx *upperstore.Tx, ref func(*node) uint64) error {
		return tx.SetXattr(ref(n), name, value)
	})
}

// ListXattr names the extended attributes of a node. A node that only the base tree shows has none.
func (f *FS) ListXattr(ctx context.Context, h Handle) ([]string, error) {
	n, err := f.node(h)
	if err != nil {
		return nil, err
	}
	u := n.unode.Load()
	if u == 0 {
		return nil, nil
	}
	names, err := f.st.ListXattr(u)
	return names, errno(err)
}

// RemoveXattr deletes an extended attribute. A value that is empty is a value, not a removal.
func (f *FS) RemoveXattr(ctx context.Context, h Handle, name string) error {
	n, err := f.node(h)
	if err != nil {
		return err
	}
	defer f.mutating()()
	u := n.unode.Load()
	if u == 0 {
		return ErrNoAttr
	}
	return errno(f.st.RemoveXattr(u, name))
}
