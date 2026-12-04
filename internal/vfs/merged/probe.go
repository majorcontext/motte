package merged

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"syscall"

	"github.com/majorcontext/motte/internal/vfs/lower"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

// found is what a probe learns of one name of a directory. It is read from the store and the base tree without
// FS.mu, and checked again under FS.mu before an operation uses it.
type found struct {
	upper    bool
	whiteout bool
	lower    bool
	unode    uint64
	kind     Kind
	attr     upperstore.Attr
	// base is the base node of a lower entry, or the origin directory of an upper directory.
	base    lower.BaseNode
	hasBase bool
	// baseHas says that the base tree shows the name in this directory, hidden or not.
	baseHas bool
	target  string
}

func (fd found) exists() bool { return fd.upper || fd.lower }

func kindOf(b lower.BaseNode) Kind {
	switch {
	case b.Dir():
		return KindDir
	case b.Symlink():
		return KindSymlink
	}
	return KindFile
}

func fromStore(k upperstore.Kind) Kind { return Kind(k) }

func checkName(name string) error {
	switch {
	case name == "" || name == "." || name == ".." || strings.Contains(name, "/"):
		return syscall.EINVAL
	case len(name) > maxName:
		return syscall.ENAMETOOLONG
	}
	return nil
}

// probe reads the name in dir. Upper entries and whiteouts come first, then the base tree.
func (f *FS) probe(ctx context.Context, dir *node, name string) (found, error) {
	var fd found
	if u := dir.unode.Load(); u != 0 {
		e, err := f.st.Lookup(u, name)
		switch {
		case err == nil && e.Whiteout:
			fd.whiteout = true
		case err == nil:
			fd.upper, fd.unode, fd.kind = true, e.Unode, fromStore(e.Kind)
		case !errors.Is(err, fs.ErrNotExist):
			return fd, errno(err)
		}
	}
	var kid lower.BaseNode
	if dir.merges() {
		var err error
		switch kid, err = f.v.BaseChild(ctx, dir.base, name); {
		case err == nil:
			fd.baseHas = true
		case !errors.Is(err, fs.ErrNotExist):
			return fd, errno(err)
		}
	}
	switch {
	case fd.upper:
		return fd, f.probeUpper(ctx, &fd)
	case fd.baseHas && !fd.whiteout:
		fd.lower, fd.kind, fd.base, fd.hasBase = true, kindOf(kid), kid, true
		if fd.kind == KindSymlink {
			t, err := f.v.BaseReadLink(ctx, kid)
			if err != nil {
				return fd, errno(err)
			}
			fd.target = string(t)
		}
	}
	return fd, nil
}

// probeUpper reads the attributes of an upper entry and, for a directory that merges the base, its origin node.
func (f *FS) probeUpper(ctx context.Context, fd *found) error {
	a, err := f.st.GetAttr(fd.unode)
	if err != nil {
		return errno(err)
	}
	fd.attr = a
	if fd.kind == KindDir && a.Origin != "" && !a.Opaque {
		if fd.base, err = f.v.BaseResolve(ctx, a.Origin); err != nil {
			return errno(err)
		}
		fd.hasBase = true
	}
	return nil
}

type slot struct {
	dir  *node
	name string
	fd   found
}

// same reports whether the store still answers for the name as the probe saw it.
func (f *FS) same(s *slot) bool {
	u := s.dir.unode.Load()
	if u == 0 {
		return !s.fd.upper && !s.fd.whiteout
	}
	e, err := f.st.Lookup(u, s.name)
	switch {
	case err != nil:
		return !s.fd.upper && !s.fd.whiteout
	case e.Whiteout:
		return s.fd.whiteout
	}
	return s.fd.upper && e.Unode == s.fd.unode
}

const maxAttempts = 64

// locked probes every slot without FS.mu, takes FS.mu, and runs fn when no slot changed in between. fn runs with
// FS.mu held and so reads no base tree.
func (f *FS) locked(ctx context.Context, slots []*slot, fn func() error) error {
	for range maxAttempts {
		for _, s := range slots {
			fd, err := f.probe(ctx, s.dir, s.name)
			if err != nil {
				return err
			}
			s.fd = fd
		}
		f.mu.Lock()
		fresh := true
		for _, s := range slots {
			fresh = fresh && f.same(s)
		}
		if !fresh {
			f.mu.Unlock()
			continue
		}
		err := fn()
		f.mu.Unlock()
		return err
	}
	return syscall.EAGAIN
}

// objFor returns the object of a probed name with one count held. An object that a handle already holds is
// found by its unode or its base path.
func (f *FS) objFor(dir *node, name string, fd found) (*node, error) {
	var n *node
	if fd.upper {
		if n = f.byUnode[fd.unode]; n == nil {
			n = &node{kind: fd.kind, base: fd.base, hasBase: fd.hasBase, parent: dir, name: name}
			n.unode.Store(fd.unode)
		}
	} else if n = f.byBase[fd.base.Path()]; n == nil {
		n = &node{kind: fd.kind, base: fd.base, hasBase: true, parent: dir, name: name}
		if fd.kind == KindSymlink {
			n.target.Store(&fd.target)
		}
	}
	return n, f.retain(n)
}

func storeKind(k Kind) upperstore.Kind { return upperstore.Kind(k) }

// promote gives a lower node a unode, with the records of its ancestors first. The caller holds mu.
func (f *FS) promote(n *node) error {
	if n.unode.Load() != 0 {
		return nil
	}
	p := n.parent
	if p == nil {
		return syscall.ESTALE
	}
	if err := f.promote(p); err != nil {
		return err
	}
	nn := upperstore.NewNode{Kind: storeKind(n.kind), Mode: lowerMode(n.base), Origin: n.base.Path()}
	if n.kind == KindSymlink {
		t := n.target.Load()
		if t == nil {
			return syscall.EIO
		}
		nn.Origin, nn.Target = "", *t
	}
	u, err := f.st.Create(p.unode.Load(), n.name, nn)
	if err != nil {
		return errno(err)
	}
	return f.adopt(n, u)
}

// adopt records the unode of a lower node and moves its registration.
func (f *FS) adopt(n *node, u uint64) error {
	if n.refs > 0 {
		if f.byBase[n.base.Path()] == n {
			delete(f.byBase, n.base.Path())
		}
		if err := f.st.Pin(u); err != nil {
			return errno(err)
		}
		n.pinned, f.byUnode[u] = true, n
	}
	n.unode.Store(u)
	return nil
}

func lowerMode(b lower.BaseNode) uint32 {
	switch {
	case b.Dir():
		return 0o755
	case b.Symlink():
		return 0o777
	case b.Exec():
		return 0o755
	}
	return 0o644
}
