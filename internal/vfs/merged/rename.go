package merged

import (
	"context"
	"github.com/majorcontext/motte/internal/vfs/lower"
	"syscall"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

// Rename moves an entry and replaces the target. A base entry moves without a copy: the moved node keeps its
// origin, and a whiteout hides the old name. The checks and the change run in one critical section.
func (f *FS) Rename(ctx context.Context, od Handle, oldName string, nd Handle, newName string) (err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpRename)
	defer func() { op.End(err, 0) }()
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
	src := &slot{dir: from, name: oldName}
	if from == to && oldName == newName {
		src.exists = true
		return f.locked(ctx, true, []*slot{src}, func() error { return f.renameLocked(src, src) })
	}
	dst := &slot{dir: to, name: newName, kids: true}
	return f.locked(ctx, true, []*slot{src, dst}, func() error { return f.renameLocked(src, dst) })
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

func (f *FS) checkReplace(src, dst *slot) error {
	switch {
	case !dst.fd.exists():
		return nil
	case src.fd.kind == KindDir && dst.fd.kind != KindDir:
		return syscall.ENOTDIR
	case src.fd.kind != KindDir && dst.fd.kind == KindDir:
		return syscall.EISDIR
	case dst.fd.kind == KindDir:
		if empty, err := f.emptyLocked(dst.fd); err != nil || !empty {
			return cmpErr(err, syscall.ENOTEMPTY)
		}
	}
	return nil
}

func (f *FS) renameLocked(src, dst *slot) error {
	switch {
	case !src.fd.exists():
		return syscall.ENOENT
	case src.dir == dst.dir && src.name == dst.name:
		return nil
	}
	if err := f.checkReplace(src, dst); err != nil {
		return err
	}
	sn, err := f.objFor(src.dir, src.name, src.fd)
	if err != nil {
		return err
	}
	defer f.release(sn)
	if sn.kind == KindDir && below(dst.dir, sn) {
		return syscall.EINVAL
	}
	var dn *node
	nodes := []*node{src.dir, dst.dir}
	if dst.fd.exists() {
		if dn, err = f.objFor(dst.dir, dst.name, dst.fd); err != nil {
			return err
		}
		defer f.release(dn)
		if dn == sn {
			return nil
		}
		if dn.refs > 1 {
			nodes = append(nodes, dn)
		}
	}
	err = f.promoted(nodes, func(tx *upperstore.Tx, ref func(*node) uint64) error {
		od, nd := ref(src.dir), ref(dst.dir)
		if sn.unode.Load() != 0 {
			return tx.Rename(od, src.name, nd, dst.name, src.fd.baseHas)
		}
		nn := upperstore.NewNode{Kind: storeKind(sn.kind), Mode: lowerMode(sn.base), Origin: sn.base.Path(), FromBase: true, FileID: lowerID(sn.base.Path())}
		if sn.kind == KindSymlink {
			nn.Origin, nn.Target = "", src.fd.target
		}
		return tx.RenameBase(od, src.name, nn, nd, dst.name)
	})
	if err != nil {
		return err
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
		if err := f.adopt(sn, e.Unode, false); err != nil {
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
