package merged

import (
	"context"
	"syscall"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

// Rename moves an entry and replaces the target. A base entry moves without a copy: the moved node keeps its
// origin, and a whiteout hides the old name.
func (f *FS) Rename(ctx context.Context, od Handle, oldName string, nd Handle, newName string) error {
	from, err := f.dirNode(od)
	if err != nil {
		return err
	}
	to, err := f.dirNode(nd)
	if err != nil {
		return err
	}
	if err := checkName(oldName); err != nil {
		return err
	}
	if err := checkName(newName); err != nil {
		return err
	}
	src, dst := &slot{dir: from, name: oldName}, &slot{dir: to, name: newName}
	for range maxAttempts {
		if err := f.checkRename(ctx, src, dst); err != nil {
			return err
		}
		if from == to && oldName == newName {
			return nil
		}
		err := f.locked(ctx, []*slot{src, dst}, func() error { return f.renameLocked(src, dst) })
		if err != errStale {
			return err
		}
	}
	return syscall.EAGAIN
}

// checkRename probes both names and refuses what the call cannot do, before any record.
func (f *FS) checkRename(ctx context.Context, src, dst *slot) error {
	var err error
	if src.fd, err = f.probe(ctx, src.dir, src.name); err != nil {
		return err
	}
	if dst.fd, err = f.probe(ctx, dst.dir, dst.name); err != nil {
		return err
	}
	switch {
	case !src.fd.exists():
		return syscall.ENOENT
	case !dst.fd.exists():
		return nil
	case src.fd.kind == KindDir && dst.fd.kind != KindDir:
		return syscall.ENOTDIR
	case src.fd.kind != KindDir && dst.fd.kind == KindDir:
		return syscall.EISDIR
	case dst.fd.kind == KindDir:
		if empty, err := f.mergedEmpty(ctx, dst.fd); err != nil || !empty {
			return cmpErr(err, syscall.ENOTEMPTY)
		}
	}
	return nil
}

// below reports whether d is n or lies under it.
func below(d, n *node) bool {
	for ; d != nil; d = d.parent {
		if d == n {
			return true
		}
	}
	return false
}

func (f *FS) renameLocked(src, dst *slot) error {
	sn, err := f.objFor(src.dir, src.name, src.fd)
	if err != nil {
		return err
	}
	defer f.release(sn)
	if sn.kind == KindDir && below(dst.dir, sn) {
		return syscall.EINVAL
	}
	var dn *node
	if dst.fd.exists() {
		if dn, err = f.objFor(dst.dir, dst.name, dst.fd); err != nil {
			return err
		}
		defer f.release(dn)
		if dn == sn {
			return nil
		}
		if dn.refs > 1 {
			if err := f.promote(dn); err != nil {
				return err
			}
		}
	}
	if err := f.promote(src.dir); err != nil {
		return err
	}
	if err := f.promote(dst.dir); err != nil {
		return err
	}
	od, nd := src.dir.unode.Load(), dst.dir.unode.Load()
	if u := sn.unode.Load(); u != 0 {
		err = f.st.Rename(od, src.name, nd, dst.name, src.fd.baseHas)
	} else {
		nn := upperstore.NewNode{Kind: storeKind(sn.kind), Mode: lowerMode(sn.base), Origin: sn.base.Path()}
		if sn.kind == KindSymlink {
			nn.Origin, nn.Target = "", src.fd.target
		}
		err = f.st.RenameBase(od, src.name, nn, nd, dst.name)
	}
	if err != nil {
		return errno(err)
	}
	return f.settle(sn, dn, dst)
}

// settle moves the object of the source to its new place and detaches the object that the target had.
func (f *FS) settle(sn, dn *node, dst *slot) error {
	if sn.unode.Load() == 0 {
		e, err := f.st.Lookup(dst.dir.unode.Load(), dst.name)
		if err != nil {
			return errno(err)
		}
		if err := f.adopt(sn, e.Unode); err != nil {
			return err
		}
	}
	if dn != nil {
		if err := f.move(dn, nil, ""); err != nil {
			return err
		}
	}
	return f.move(sn, dst.dir, dst.name)
}
