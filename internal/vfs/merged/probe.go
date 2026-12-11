package merged

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"syscall"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/upperstore"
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
	// kids names the base children of a directory, when the slot asked for them.
	kids map[string]bool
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

// seen is what the store says of one name at one moment: the entry and, for an upper entry that is no whiteout,
// its attributes. gone says that the directory itself is removed or unknown.
type seen struct {
	gone bool
	has  bool
	e    upperstore.DirEntry
	attr upperstore.Attr
}

// errRetry says that a store answer no longer fits an earlier one.
var errRetry = errors.New("merged: the store changed under a probe")

// look reads the name in dir from the store. A node that is gone between the two reads gives errRetry.
func (f *FS) look(dir *node, name string, attrs bool) (seen, error) {
	var sn seen
	u := dir.unode.Load()
	if u == 0 {
		return sn, nil
	}
	e, err := f.st.Lookup(u, name)
	switch {
	case errors.Is(err, upperstore.ErrDirGone):
		sn.gone = true
		return sn, nil
	case errors.Is(err, fs.ErrNotExist):
		return sn, nil
	case err != nil:
		return sn, errno(err)
	}
	sn.has, sn.e = true, e
	if e.Whiteout || !attrs {
		return sn, nil
	}
	f.at(PointRead)
	if sn.attr, err = f.st.GetAttr(e.Unode); errors.Is(err, fs.ErrNotExist) {
		return sn, errRetry
	} else if err != nil {
		return sn, errno(err)
	}
	return sn, nil
}

// sameAs reports whether b answers for the name as a did.
func (a seen) sameAs(b seen) bool {
	return a.gone == b.gone && a.has == b.has && a.e == b.e && a.attr.Origin == b.attr.Origin && a.attr.Opaque == b.attr.Opaque && a.attr.Kind == b.attr.Kind
}

// probe reads the name in dir: the store first, then the base tree for what the store does not hide. It runs
// without FS.mu, so locked reads the store again under FS.mu and compares. A caller that changes the view needs
// the base entry of a hidden name too, to decide on a whiteout or an opaque directory.
func (f *FS) probe(ctx context.Context, s *slot, mut bool) (found, seen, error) {
	dir, name, kids := s.dir, s.name, s.kids
	var fd found
	sn, err := f.look(dir, name, !s.exists)
	if err != nil || sn.gone {
		return fd, sn, err
	}
	switch {
	case sn.has && sn.e.Whiteout:
		fd.whiteout = true
	case sn.has:
		fd.upper, fd.unode, fd.kind, fd.attr = true, sn.e.Unode, fromStore(sn.e.Kind), sn.attr
	}
	var kid lower.BaseNode
	if dir.merges() && (mut && !s.exists || !sn.has) {
		switch kid, err = f.v.BaseChild(ctx, dir.base, name); {
		case err == nil:
			fd.baseHas = true
		case !errors.Is(err, fs.ErrNotExist):
			return fd, sn, errnoIn(ctx, err)
		}
	}
	switch {
	case fd.upper:
		if !s.exists && fd.kind == KindDir && fd.attr.Origin != "" && !fd.attr.Opaque {
			if fd.base, err = f.v.BaseResolve(ctx, fd.attr.Origin); err != nil {
				return fd, sn, errnoIn(ctx, err)
			}
			fd.hasBase = true
		}
	case fd.baseHas && !fd.whiteout:
		fd.lower, fd.kind, fd.base, fd.hasBase = true, kindOf(kid), kid, true
		if fd.kind == KindSymlink && !s.exists {
			t, err := f.v.BaseReadLink(ctx, kid)
			if err != nil {
				return fd, sn, errnoIn(ctx, err)
			}
			fd.target = string(t)
		}
	}
	if kids && !s.exists && fd.kind == KindDir && fd.hasBase {
		cs, err := f.v.BaseChildren(ctx, fd.base)
		if err != nil {
			return fd, sn, errnoIn(ctx, err)
		}
		fd.kids = make(map[string]bool, len(cs))
		for _, c := range cs {
			fd.kids[c.Path()[lastSlash(c.Path())+1:]] = true
		}
	}
	return fd, sn, nil
}

type slot struct {
	dir  *node
	name string
	kids bool
	// exists says that the call needs only whether the name exists: the probe reads the entry of the parent, and no
	// attribute, origin, target or child.
	exists bool
	fd     found
	sn     seen
}

// optimisticAttempts is the number of tries of a call that run beside the other calls before one holds them off.
const optimisticAttempts = 3

// locked probes every slot without FS.mu, takes FS.mu, reads the store again for every slot, and runs fn when
// every answer is the one that the probe saw. fn checks what it needs and changes the store in this one critical
// section, and reads no base tree. A store answer that differs, or an error that only a race explains, probes
// again. After a few tries the last one takes the gate, which holds every call that changes the view off, so the
// call always ends with an answer that was true at one sequence. A call that changes the view passes mut, and
// then holds the gate shared for each try.
func (f *FS) locked(ctx context.Context, mut bool, slots []*slot, fn func() error) error {
	for i := 0; i <= optimisticAttempts; i++ {
		last := i == optimisticAttempts
		done, err := f.attempt(ctx, mut, last, slots, fn)
		if done {
			return err
		}
	}
	return syscall.EAGAIN
}

func (f *FS) attempt(ctx context.Context, mut, last bool, slots []*slot, fn func() error) (bool, error) {
	switch {
	case last:
		f.gate.Lock()
		defer f.gate.Unlock()
	case mut:
		f.gate.RLock()
		defer f.gate.RUnlock()
	}
	for _, s := range slots {
		fd, sn, err := f.probe(ctx, s, mut)
		if errors.Is(err, errRetry) {
			return false, nil
		} else if err != nil {
			return true, err
		}
		s.fd, s.sn = fd, sn
	}
	f.at(PointProbed)
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, s := range slots {
		sn, err := f.look(s.dir, s.name, !s.exists)
		if err != nil && !errors.Is(err, errRetry) {
			return true, err
		}
		if err != nil || !s.sn.sameAs(sn) {
			return false, nil
		}
		s.fd.attr = sn.attr
	}
	for _, s := range slots {
		if s.sn.gone {
			return true, syscall.ENOENT
		}
	}
	return true, fn()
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
