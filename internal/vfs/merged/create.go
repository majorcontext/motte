package merged

import (
	"context"
	"github.com/majorcontext/motte/internal/vfs/lower"
	"syscall"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

// make creates a new node in a directory and makes a handle for it.
func (f *FS) make(ctx context.Context, d Handle, name string, nn upperstore.NewNode) (Entry, error) {
	dir, err := f.dirNode(d)
	if err != nil {
		return Entry{}, err
	}
	if err := checkName(name); err != nil {
		return Entry{}, err
	}
	if len(nn.Target) > maxLink || nn.Kind == upperstore.KindSymlink && nn.Target == "" {
		return Entry{}, syscall.ENAMETOOLONG
	}
	s := &slot{dir: dir, name: name}
	var out Entry
	err = f.locked(ctx, true, []*slot{s}, func() error {
		if s.fd.exists() {
			return syscall.EEXIST
		}
		nn.Opaque = nn.Kind == upperstore.KindDir && s.fd.baseHas
		var u uint64
		err := f.promoted([]*node{dir}, func(tx *upperstore.Tx, ref func(*node) uint64) (err error) {
			u, err = tx.Create(ref(dir), name, nn)
			return err
		})
		if err != nil {
			return err
		}
		n := &node{kind: fromStore(nn.Kind), parent: dir, name: name}
		n.unode.Store(u)
		if err := f.retain(n); err != nil {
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

func (f *FS) Create(ctx context.Context, d Handle, name string, mode uint32) (_ Entry, err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpCreate)
	defer func() { op.End(err, 0) }()
	return f.make(ctx, d, name, upperstore.NewNode{Kind: upperstore.KindFile, Mode: mode & 0o7777})
}

func (f *FS) Mkdir(ctx context.Context, d Handle, name string, mode uint32) (_ Entry, err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpMkdir)
	defer func() { op.End(err, 0) }()
	return f.make(ctx, d, name, upperstore.NewNode{Kind: upperstore.KindDir, Mode: mode & 0o7777})
}

func (f *FS) Symlink(ctx context.Context, d Handle, name, target string) (_ Entry, err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpSymlink)
	defer func() { op.End(err, 0) }()
	return f.make(ctx, d, name, upperstore.NewNode{Kind: upperstore.KindSymlink, Mode: 0o777, Target: target})
}

// Mknod makes a node that the view keeps and no tool reads: a fifo, a socket or a device.
func (f *FS) Mknod(ctx context.Context, d Handle, name string, mode uint32) (_ Entry, err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpCreate)
	defer func() { op.End(err, 0) }()
	return f.make(ctx, d, name, upperstore.NewNode{Kind: upperstore.KindSpecial, Mode: mode & 0o7777})
}

// Link answers ENOTSUP: the view has no hard links.
func (f *FS) Link(ctx context.Context, h, d Handle, name string) error { return syscall.ENOTSUP }

// emptyLocked reports whether a probed directory has no entry in the merged view. It reads the base children
// that the probe took and the entries that the store holds now.
func (f *FS) emptyLocked(fd found) (bool, error) {
	named := map[string]bool{}
	if fd.upper {
		es, err := f.st.ReadDir(fd.unode)
		if err != nil {
			return false, errno(err)
		}
		for _, e := range es {
			if !e.Whiteout {
				return false, nil
			}
			named[e.Name] = true
		}
	}
	for name := range fd.kids {
		if !named[name] {
			return false, nil
		}
	}
	return true, nil
}

func lastSlash(p string) int {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			return i
		}
	}
	return -1
}

func (f *FS) Unlink(ctx context.Context, d Handle, name string) (err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpUnlink)
	defer func() { op.End(err, 0) }()
	return f.remove(ctx, d, name, false)
}

func (f *FS) Rmdir(ctx context.Context, d Handle, name string) (err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpRmdir)
	defer func() { op.End(err, 0) }()
	return f.remove(ctx, d, name, true)
}

// remove deletes an entry through one path. A base entry leaves a whiteout, and an object that a handle holds
// stays, with a unode, until its last handle goes. The checks and the change run in one critical section.
func (f *FS) remove(ctx context.Context, d Handle, name string, wantDir bool) error {
	dir, err := f.dirNode(d)
	if err != nil {
		return err
	}
	if err := checkName(name); err != nil {
		return err
	}
	s := &slot{dir: dir, name: name, kids: wantDir}
	return f.locked(ctx, true, []*slot{s}, func() error {
		if err := checkRemovable(s.fd, wantDir); err != nil {
			return err
		}
		if wantDir {
			if empty, err := f.emptyLocked(s.fd); err != nil || !empty {
				return cmpErr(err, syscall.ENOTEMPTY)
			}
		}
		return f.removeLocked(dir, s)
	})
}

func cmpErr(err, def error) error {
	if err != nil {
		return err
	}
	return def
}

func checkRemovable(fd found, wantDir bool) error {
	switch {
	case !fd.exists():
		return syscall.ENOENT
	case wantDir && fd.kind != KindDir:
		return syscall.ENOTDIR
	case !wantDir && fd.kind == KindDir:
		return syscall.EISDIR
	}
	return nil
}

func (f *FS) removeLocked(dir *node, s *slot) error {
	n, err := f.objFor(dir, s.name, s.fd)
	if err != nil {
		return err
	}
	defer f.release(n)
	nodes := []*node{dir}
	if n.refs > 1 {
		nodes = append(nodes, n)
	}
	err = f.promoted(nodes, func(tx *upperstore.Tx, ref func(*node) uint64) error {
		return tx.Remove(ref(dir), s.name, s.fd.baseHas)
	})
	if err != nil {
		return err
	}
	return f.move(n, nil, "")
}
