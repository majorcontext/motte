package merged

import (
	"context"
	"errors"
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
	err = f.locked(ctx, []*slot{s}, func() error {
		if s.fd.exists() {
			return syscall.EEXIST
		}
		if err := f.promote(dir); err != nil {
			return err
		}
		nn.Opaque = nn.Kind == upperstore.KindDir && s.fd.baseHas
		u, err := f.st.Create(dir.unode.Load(), name, nn)
		if err != nil {
			return errno(err)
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

func (f *FS) Create(ctx context.Context, d Handle, name string, mode uint32) (Entry, error) {
	return f.make(ctx, d, name, upperstore.NewNode{Kind: upperstore.KindFile, Mode: mode & 0o7777})
}

func (f *FS) Mkdir(ctx context.Context, d Handle, name string, mode uint32) (Entry, error) {
	return f.make(ctx, d, name, upperstore.NewNode{Kind: upperstore.KindDir, Mode: mode & 0o7777})
}

func (f *FS) Symlink(ctx context.Context, d Handle, name, target string) (Entry, error) {
	return f.make(ctx, d, name, upperstore.NewNode{Kind: upperstore.KindSymlink, Mode: 0o777, Target: target})
}

// Mknod makes a node that the view keeps and no tool reads: a fifo, a socket or a device.
func (f *FS) Mknod(ctx context.Context, d Handle, name string, mode uint32) (Entry, error) {
	return f.make(ctx, d, name, upperstore.NewNode{Kind: upperstore.KindSpecial, Mode: mode & 0o7777})
}

// Link answers ENOTSUP: the view has no hard links.
func (f *FS) Link(ctx context.Context, h, d Handle, name string) error { return syscall.ENOTSUP }

// mergedEmpty reports whether a probed directory has no entry in the merged view. It reads the store and the
// base tree, so a caller runs it before it takes mu; a later entry makes the store refuse the removal.
func (f *FS) mergedEmpty(ctx context.Context, fd found) (bool, error) {
	names := map[string]bool{}
	if fd.upper {
		es, err := f.st.ReadDir(fd.unode)
		if err != nil {
			return false, errno(err)
		}
		for _, e := range es {
			if !e.Whiteout {
				return false, nil
			}
			names[e.Name] = true
		}
	}
	if fd.hasBase {
		kids, err := f.v.BaseChildren(ctx, fd.base)
		if err != nil {
			return false, errno(err)
		}
		for _, k := range kids {
			if !names[k.Path()[lastSlash(k.Path())+1:]] {
				return false, nil
			}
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

func (f *FS) Unlink(ctx context.Context, d Handle, name string) error {
	return f.remove(ctx, d, name, false)
}

func (f *FS) Rmdir(ctx context.Context, d Handle, name string) error {
	return f.remove(ctx, d, name, true)
}

// remove deletes an entry through one path. A base entry leaves a whiteout, and an object that a handle holds
// stays, with a unode, until its last handle goes.
func (f *FS) remove(ctx context.Context, d Handle, name string, wantDir bool) error {
	dir, err := f.dirNode(d)
	if err != nil {
		return err
	}
	if err := checkName(name); err != nil {
		return err
	}
	s := &slot{dir: dir, name: name}
	for range maxAttempts {
		fd, err := f.probe(ctx, dir, name)
		if err != nil {
			return err
		}
		if err := checkRemovable(fd, wantDir); err != nil {
			return err
		}
		if wantDir {
			if empty, err := f.mergedEmpty(ctx, fd); err != nil || !empty {
				return cmpErr(err, syscall.ENOTEMPTY)
			}
		}
		err = f.locked(ctx, []*slot{s}, func() error {
			if !s.fd.exists() || s.fd.kind != fd.kind {
				return errStale
			}
			return f.removeLocked(dir, s)
		})
		if !errors.Is(err, errStale) {
			return err
		}
	}
	return syscall.EAGAIN
}

var errStale = errors.New("merged: the entry changed")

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
	if n.refs > 1 {
		if err := f.promote(n); err != nil {
			return err
		}
	}
	if err := f.promote(dir); err != nil {
		return err
	}
	if err := f.st.Remove(dir.unode.Load(), s.name, s.fd.baseHas); err != nil {
		return errno(err)
	}
	return f.move(n, nil, "")
}
