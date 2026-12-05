package fskit

import (
	"syscall"

	"github.com/majorcontext/motte/fskitwire"
	"github.com/majorcontext/motte/internal/vfs/merged"
)

type item struct {
	id  uint64
	typ string
}

func (c *conn) own(h uint64) (item, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if it, ok := c.items[merged.Handle(h)]; ok {
		return it, nil
	}
	return item{}, syscall.ESTALE
}

func (c *conn) track(e merged.Entry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.items[e.Handle] = item{id: e.FileID, typ: typeOf(e.Kind)}
}

// publish keeps a listing of a handle that the connection still holds. A forget that took the handle first leaves
// no listing behind.
func (c *conn) publish(k listKey, l *listing) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, held := c.items[k.h]; !held {
		return syscall.ESTALE
	}
	c.s.lists.keep(k, l)
	return nil
}

// continued reads under the lock that forget takes, so a forgotten handle answers ESTALE and not EBADCOOKIE.
func (c *conn) continued(k listKey) (*listing, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, held := c.items[k.h]; !held {
		return nil, syscall.ESTALE
	}
	return c.s.lists.listing(k), nil
}

func (c *conn) parentOf(h merged.Handle) (uint64, error) {
	if h == merged.RootHandle {
		return 1, nil
	}
	return c.s.fs.Parent(h)
}

func (c *conn) forget(h merged.Handle) {
	c.mu.Lock()
	_, held := c.items[h]
	if held && h != merged.RootHandle {
		delete(c.items, h)
	}
	c.mu.Unlock()
	if held && h != merged.RootHandle {
		c.s.fs.Forget(h)
		c.s.lists.drop(c, h)
	}
}

func typeOf(k merged.Kind) string {
	switch k {
	case merged.KindDir:
		return fskitwire.TypeDir
	case merged.KindSymlink:
		return fskitwire.TypeSymlink
	case merged.KindSpecial:
		return fskitwire.TypeSocket
	}
	return fskitwire.TypeFile
}

func wireAttr(a merged.Attr, parent uint64) fskitwire.Attr {
	typ, nlink, size := typeOf(a.Kind), uint32(1), uint64(a.Size)
	if a.Kind == merged.KindDir {
		nlink = 2
	}
	alloc, flags, mode := (size+4095)&^4095, uint32(0), a.Mode
	t := func(ns int64) *fskitwire.Time { v := fskitwire.TimeOf(ns); return &v }
	return fskitwire.Attr{Ino: &a.FileID, Type: &typ, Mode: &mode, Nlink: &nlink, UID: &a.UID, GID: &a.GID, Size: &size,
		Alloc: &alloc, Atime: t(a.Atime), Mtime: t(a.Mtime), Ctime: t(a.Ctime), Btime: t(min(a.Mtime, a.Ctime)),
		Flags: &flags, Parent: &parent}
}

func (c *conn) dispatch(req fskitwire.Request, body []byte) (any, []byte) {
	h, id, ctx, fs := merged.Handle(req.Node), req.ID, c.ctx, c.s.fs
	switch req.Op {
	case fskitwire.OpActivate:
		a, err := fs.GetAttr(ctx, merged.RootHandle)
		if err != nil {
			return failure(id, err), nil
		}
		return fskitwire.NodeAnswer{ID: id, Node: uint64(merged.RootHandle), Attr: wireAttr(a, 1)}, nil
	case fskitwire.OpLookup:
		return c.entry(req, func(d merged.Handle) (merged.Entry, error) { return fs.Lookup(ctx, d, string(req.Name)) }), nil
	case fskitwire.OpCreate:
		return c.entry(req, func(d merged.Handle) (merged.Entry, error) { return c.create(d, req) }), nil
	case fskitwire.OpSymlink:
		return c.entry(req, func(d merged.Handle) (merged.Entry, error) {
			return fs.Symlink(ctx, d, string(req.Name), string(req.Target))
		}), nil
	case fskitwire.OpGetAttr:
		if _, err := c.own(req.Node); err != nil {
			return failure(id, err), nil
		}
		a, err := fs.GetAttr(ctx, h)
		if err != nil {
			return failure(id, err), nil
		}
		parent, err := c.parentOf(h)
		if err != nil {
			return failure(id, err), nil
		}
		return fskitwire.AttrAnswer{ID: id, Attr: wireAttr(a, parent).Only(req.Want)}, nil
	case fskitwire.OpSetAttr:
		return c.setattr(req), nil
	case fskitwire.OpReadDir:
		return c.readdir(req), nil
	case fskitwire.OpReadLink:
		if _, err := c.own(req.Node); err != nil {
			return failure(id, err), nil
		}
		t, err := fs.ReadLink(ctx, h)
		if err != nil {
			return failure(id, err), nil
		}
		return fskitwire.TargetAnswer{ID: id, Target: []byte(t)}, nil
	case fskitwire.OpRename:
		return c.rename(req), nil
	case fskitwire.OpRemove:
		return c.remove(req), nil
	case fskitwire.OpForget:
		c.forget(h)
		return fskitwire.Answer{ID: id}, nil
	case fskitwire.OpMounted, fskitwire.OpUnmounted, fskitwire.OpDeactivate:
		return fskitwire.Answer{ID: id}, nil
	case fskitwire.OpSync:
		return ack(id, fs.Sync(ctx)), nil
	}
	return c.data(req, body)
}

func ack(id uint64, err error) any {
	if err != nil {
		return failure(id, err)
	}
	return fskitwire.Answer{ID: id}
}

func (c *conn) entry(req fskitwire.Request, call func(merged.Handle) (merged.Entry, error)) any {
	dir, err := c.own(req.Dir)
	if err != nil {
		return failure(req.ID, err)
	}
	e, err := call(merged.Handle(req.Dir))
	if err != nil {
		return failure(req.ID, err)
	}
	c.track(e)
	return fskitwire.NodeAnswer{ID: req.ID, Node: uint64(e.Handle), Attr: wireAttr(e.Attr, dir.id)}
}

func (c *conn) create(d merged.Handle, req fskitwire.Request) (merged.Entry, error) {
	mode := uint32(0o644)
	if req.Type == fskitwire.TypeDir {
		mode = 0o755
	}
	if req.Mode != nil {
		mode = *req.Mode
	}
	name := string(req.Name)
	switch req.Type {
	case fskitwire.TypeFile:
		return c.s.fs.Create(c.ctx, d, name, mode)
	case fskitwire.TypeDir:
		return c.s.fs.Mkdir(c.ctx, d, name, mode)
	case fskitwire.TypeSocket:
		return c.s.fs.Mknod(c.ctx, d, name, mode)
	}
	return merged.Entry{}, syscall.ENOTSUP
}

func (c *conn) setattr(req fskitwire.Request) any {
	if _, err := c.own(req.Node); err != nil {
		return failure(req.ID, err)
	}
	var in merged.SetAttr
	consumed := []string{}
	if req.Mode != nil {
		in.Mode, consumed = req.Mode, append(consumed, "mode")
	}
	if req.Size != nil {
		in.Size, consumed = req.Size, append(consumed, "size")
	}
	if req.Atime != nil {
		ns := req.Atime.Nanos()
		in.Atime, consumed = &ns, append(consumed, "atime")
	}
	if req.Mtime != nil {
		ns := req.Mtime.Nanos()
		in.Mtime, consumed = &ns, append(consumed, "mtime")
	}
	a, err := c.s.fs.SetAttr(c.ctx, merged.Handle(req.Node), in)
	if err != nil {
		return failure(req.ID, err)
	}
	parent, err := c.parentOf(merged.Handle(req.Node))
	if err != nil {
		return failure(req.ID, err)
	}
	return fskitwire.SetAttrAnswer{ID: req.ID, Attr: wireAttr(a, parent), Consumed: consumed}
}

func (c *conn) rename(req fskitwire.Request) any {
	if _, err := c.own(req.Dir); err != nil {
		return failure(req.ID, err)
	}
	if _, err := c.own(req.ToDir); err != nil {
		return failure(req.ID, err)
	}
	err := c.s.fs.Rename(c.ctx, merged.Handle(req.Dir), string(req.Name), merged.Handle(req.ToDir), string(req.ToName))
	if err != nil {
		return failure(req.ID, err)
	}
	return fskitwire.Answer{ID: req.ID}
}

func (c *conn) remove(req fskitwire.Request) any {
	if _, err := c.own(req.Dir); err != nil {
		return failure(req.ID, err)
	}
	var err error
	switch req.Type {
	case fskitwire.TypeDir:
		err = c.s.fs.Rmdir(c.ctx, merged.Handle(req.Dir), string(req.Name))
	case fskitwire.TypeFile:
		err = c.s.fs.Unlink(c.ctx, merged.Handle(req.Dir), string(req.Name))
	default:
		err = syscall.EINVAL
	}
	if err != nil {
		return failure(req.ID, err)
	}
	return fskitwire.Answer{ID: req.ID}
}
