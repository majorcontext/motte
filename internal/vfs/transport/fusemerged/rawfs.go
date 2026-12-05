//go:build linux

package fusemerged

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/vfs/merged"
)

const (
	rootNode  = 1
	nodeShift = 2
	ttl       = time.Hour

	xattrCreate  = 1
	xattrReplace = 2
)

type entry struct {
	h merged.Handle
	n uint64
}

type rawFS struct {
	fuse.RawFileSystem
	fs    *merged.FS
	clock clock.Clock

	xmu     sync.Mutex
	noXattr bool
	stats   sync.Map
	mu      sync.Mutex
	nodes   map[uint64]*entry

	dirs    sync.Map
	nextDir atomic.Uint64
}

func newRawFS(fs *merged.FS, c clock.Clock) *rawFS {
	r := &rawFS{RawFileSystem: fuse.NewDefaultRawFileSystem(), fs: fs, clock: c, nodes: map[uint64]*entry{rootNode: {h: merged.RootHandle, n: 1}}}
	return r
}

func (r *rawFS) String() string { return "motte-merged" }

func status(err error) fuse.Status {
	var e syscall.Errno
	switch {
	case err == nil:
		return fuse.OK
	case errors.As(err, &e):
		return fuse.Status(e)
	}
	return fuse.EIO
}

func (r *rawFS) handle(id uint64) (merged.Handle, fuse.Status) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if e := r.nodes[id]; e != nil {
		return e.h, fuse.OK
	}
	return 0, fuse.Status(syscall.ESTALE)
}

func nodeID(a merged.Attr) uint64 { return a.FileID + nodeShift }

func (r *rawFS) remember(e merged.Entry) uint64 {
	id := nodeID(e.Attr)
	r.mu.Lock()
	defer r.mu.Unlock()
	if have := r.nodes[id]; have != nil {
		have.n++
		r.fs.Forget(e.Handle)
		return id
	}
	r.nodes[id] = &entry{h: e.Handle, n: 1}
	return id
}

func (r *rawFS) Forget(id, n uint64) {
	r.count("FORGET")
	if id == rootNode {
		return
	}
	r.mu.Lock()
	e := r.nodes[id]
	if e == nil {
		r.mu.Unlock()
		return
	}
	if n < e.n {
		e.n -= n
		r.mu.Unlock()
		return
	}
	delete(r.nodes, id)
	r.mu.Unlock()
	r.fs.Forget(e.h)
}

func typeBits(k merged.Kind) uint32 {
	switch k {
	case merged.KindDir:
		return syscall.S_IFDIR
	case merged.KindSymlink:
		return syscall.S_IFLNK
	case merged.KindSpecial:
		return syscall.S_IFIFO
	}
	return syscall.S_IFREG
}

func fill(a merged.Attr, root bool, out *fuse.Attr) {
	out.Ino = a.FileID
	if root {
		out.Ino = rootNode
	}
	out.Size = uint64(a.Size)
	out.Blocks = (out.Size + 511) / 512
	out.Mode = typeBits(a.Kind) | a.Mode
	out.Nlink = 1
	if a.Kind == merged.KindDir {
		out.Nlink = 2
	}
	out.Owner = fuse.Owner{Uid: a.UID, Gid: a.GID}
	out.Blksize = 4096
	out.SetTimes(ptr(a.Atime), ptr(a.Mtime), ptr(a.Ctime))
}

func ptr(ns int64) *time.Time {
	t := time.Unix(0, ns)
	return &t
}

func (r *rawFS) fillEntry(e merged.Entry, out *fuse.EntryOut) {
	out.NodeId = r.remember(e)
	out.Generation = 0
	out.SetEntryTimeout(ttl)
	out.SetAttrTimeout(ttl)
	fill(e.Attr, false, &out.Attr)
}

func ctx(cancel <-chan struct{}) (context.Context, context.CancelFunc) {
	c, stop := context.WithCancel(context.Background())
	if cancel != nil {
		go func() {
			select {
			case <-cancel:
				stop()
			case <-c.Done():
			}
		}()
	}
	return c, stop
}

func (r *rawFS) Lookup(cancel <-chan struct{}, in *fuse.InHeader, name string, out *fuse.EntryOut) fuse.Status {
	r.count("LOOKUP")
	d, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return st
	}
	c, stop := ctx(cancel)
	defer stop()
	e, err := r.fs.Lookup(c, d, name)
	if errors.Is(err, syscall.ENOENT) {
		out.SetEntryTimeout(ttl)
		return fuse.OK
	}
	if err != nil {
		return status(err)
	}
	r.fillEntry(e, out)
	return fuse.OK
}

func (r *rawFS) GetAttr(cancel <-chan struct{}, in *fuse.GetAttrIn, out *fuse.AttrOut) fuse.Status {
	r.count("GETATTR")
	h, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return st
	}
	c, stop := ctx(cancel)
	defer stop()
	a, err := r.fs.GetAttr(c, h)
	if err != nil {
		return status(err)
	}
	out.SetTimeout(ttl)
	fill(a, in.NodeId == rootNode, &out.Attr)
	return fuse.OK
}

func (r *rawFS) SetAttr(cancel <-chan struct{}, in *fuse.SetAttrIn, out *fuse.AttrOut) fuse.Status {
	r.count("SETATTR")
	h, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return st
	}
	if in.Valid&(fuse.FATTR_UID|fuse.FATTR_GID) != 0 {
		c, stop := ctx(cancel)
		cur, err := r.fs.GetAttr(c, h)
		stop()
		if err != nil {
			return status(err)
		}
		if (in.Valid&fuse.FATTR_UID != 0 && in.Uid != cur.UID) || (in.Valid&fuse.FATTR_GID != 0 && in.Gid != cur.GID) {
			return fuse.Status(syscall.EPERM)
		}
	}
	var s merged.SetAttr
	if m, ok := in.GetMode(); ok {
		m &= 0o7777
		s.Mode = &m
	}
	if in.Valid&fuse.FATTR_KILL_SUIDGID != 0 {
		c, stop := ctx(cancel)
		cur, err := r.fs.GetAttr(c, h)
		stop()
		if err != nil {
			return status(err)
		}
		m := cur.Mode
		if s.Mode != nil {
			m = *s.Mode
		}
		m &^= 0o6000
		s.Mode = &m
	}
	if sz, ok := in.GetSize(); ok {
		v := int64(sz)
		s.Size = &v
	}
	now := r.clock.Now().UnixNano()
	if at, ok := in.GetATime(); ok {
		v := at.UnixNano()
		s.Atime = &v
	} else if in.Valid&fuse.FATTR_ATIME_NOW != 0 {
		s.Atime = &now
	}
	if mt, ok := in.GetMTime(); ok {
		v := mt.UnixNano()
		s.Mtime = &v
	} else if in.Valid&fuse.FATTR_MTIME_NOW != 0 {
		s.Mtime = &now
	}
	c, stop := ctx(cancel)
	defer stop()
	a, err := r.fs.SetAttr(c, h, s)
	if err != nil {
		return status(err)
	}
	out.SetTimeout(ttl)
	fill(a, in.NodeId == rootNode, &out.Attr)
	return fuse.OK
}

func (r *rawFS) make(cancel <-chan struct{}, in *fuse.InHeader, out *fuse.EntryOut, do func(context.Context, merged.Handle) (merged.Entry, error)) fuse.Status {
	d, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return st
	}
	c, stop := ctx(cancel)
	defer stop()
	e, err := do(c, d)
	if err != nil {
		return status(err)
	}
	r.fillEntry(e, out)
	return fuse.OK
}

func (r *rawFS) Mknod(cancel <-chan struct{}, in *fuse.MknodIn, name string, out *fuse.EntryOut) fuse.Status {
	r.count("MKNOD")
	return r.make(cancel, &in.InHeader, out, func(c context.Context, d merged.Handle) (merged.Entry, error) {
		switch in.Mode & syscall.S_IFMT {
		case syscall.S_IFREG:
			return r.fs.Create(c, d, name, in.Mode&0o7777)
		case syscall.S_IFIFO:
			return r.fs.Mknod(c, d, name, in.Mode&0o7777)
		}
		return merged.Entry{}, syscall.EPERM
	})
}

func (r *rawFS) Mkdir(cancel <-chan struct{}, in *fuse.MkdirIn, name string, out *fuse.EntryOut) fuse.Status {
	r.count("MKDIR")
	return r.make(cancel, &in.InHeader, out, func(c context.Context, d merged.Handle) (merged.Entry, error) {
		return r.fs.Mkdir(c, d, name, in.Mode&0o7777)
	})
}

func (r *rawFS) Symlink(cancel <-chan struct{}, in *fuse.InHeader, target, name string, out *fuse.EntryOut) fuse.Status {
	r.count("SYMLINK")
	return r.make(cancel, in, out, func(c context.Context, d merged.Handle) (merged.Entry, error) {
		return r.fs.Symlink(c, d, name, target)
	})
}

func (r *rawFS) Create(cancel <-chan struct{}, in *fuse.CreateIn, name string, out *fuse.CreateOut) fuse.Status {
	r.count("CREATE")
	return r.make(cancel, &in.InHeader, &out.EntryOut, func(c context.Context, d merged.Handle) (merged.Entry, error) {
		return r.fs.Create(c, d, name, in.Mode&0o7777)
	})
}

func (r *rawFS) Unlink(cancel <-chan struct{}, in *fuse.InHeader, name string) fuse.Status {
	r.count("UNLINK")
	d, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return st
	}
	c, stop := ctx(cancel)
	defer stop()
	return status(r.fs.Unlink(c, d, name))
}

func (r *rawFS) Rmdir(cancel <-chan struct{}, in *fuse.InHeader, name string) fuse.Status {
	r.count("RMDIR")
	d, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return st
	}
	c, stop := ctx(cancel)
	defer stop()
	return status(r.fs.Rmdir(c, d, name))
}

func (r *rawFS) Rename(cancel <-chan struct{}, in *fuse.RenameIn, oldName, newName string) fuse.Status {
	r.count("RENAME")
	if in.Flags != 0 {
		return fuse.Status(syscall.EINVAL)
	}
	od, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return st
	}
	nd, st := r.handle(in.Newdir)
	if st != fuse.OK {
		return st
	}
	c, stop := ctx(cancel)
	defer stop()
	return status(r.fs.Rename(c, od, oldName, nd, newName))
}

func (r *rawFS) Link(<-chan struct{}, *fuse.LinkIn, string, *fuse.EntryOut) fuse.Status {
	return fuse.Status(syscall.ENOTSUP)
}

func (r *rawFS) Readlink(cancel <-chan struct{}, in *fuse.InHeader) ([]byte, fuse.Status) {
	r.count("READLINK")
	h, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return nil, st
	}
	c, stop := ctx(cancel)
	defer stop()
	t, err := r.fs.ReadLink(c, h)
	if err != nil {
		return nil, status(err)
	}
	return []byte(t), fuse.OK
}

func (r *rawFS) Access(<-chan struct{}, *fuse.AccessIn) fuse.Status { return fuse.OK }

func (r *rawFS) GetXAttr(cancel <-chan struct{}, in *fuse.InHeader, name string, dest []byte) (uint32, fuse.Status) {
	r.count("GETXATTR")
	if r.noXattr {
		return 0, fuse.Status(syscall.ENOSYS)
	}
	h, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return 0, st
	}
	c, stop := ctx(cancel)
	defer stop()
	v, err := r.fs.GetXattr(c, h, name)
	if err != nil {
		return 0, status(err)
	}
	if len(dest) == 0 {
		return uint32(len(v)), fuse.OK
	}
	if len(dest) < len(v) {
		return uint32(len(v)), fuse.ERANGE
	}
	return uint32(copy(dest, v)), fuse.OK
}

func (r *rawFS) ListXAttr(cancel <-chan struct{}, in *fuse.InHeader, dest []byte) (uint32, fuse.Status) {
	r.count("LISTXATTR")
	if r.noXattr {
		return 0, fuse.Status(syscall.ENOSYS)
	}
	h, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return 0, st
	}
	c, stop := ctx(cancel)
	defer stop()
	names, err := r.fs.ListXattr(c, h)
	if err != nil {
		return 0, status(err)
	}
	var buf []byte
	for _, n := range names {
		buf = append(append(buf, n...), 0)
	}
	if len(dest) == 0 {
		return uint32(len(buf)), fuse.OK
	}
	if len(dest) < len(buf) {
		return uint32(len(buf)), fuse.ERANGE
	}
	return uint32(copy(dest, buf)), fuse.OK
}

func (r *rawFS) SetXAttr(cancel <-chan struct{}, in *fuse.SetXAttrIn, name string, data []byte) fuse.Status {
	r.count("SETXATTR")
	if r.noXattr {
		return fuse.Status(syscall.ENOSYS)
	}
	h, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return st
	}
	c, stop := ctx(cancel)
	defer stop()
	r.xmu.Lock()
	defer r.xmu.Unlock()
	if in.Flags&(xattrCreate|xattrReplace) != 0 {
		_, err := r.fs.GetXattr(c, h, name)
		switch {
		case in.Flags&xattrCreate != 0 && err == nil:
			return fuse.Status(syscall.EEXIST)
		case in.Flags&xattrReplace != 0 && err != nil:
			return status(err)
		}
	}
	return status(r.fs.SetXattr(c, h, name, data))
}

func (r *rawFS) RemoveXAttr(cancel <-chan struct{}, in *fuse.InHeader, name string) fuse.Status {
	r.count("REMOVEXATTR")
	if r.noXattr {
		return fuse.Status(syscall.ENOSYS)
	}
	h, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return st
	}
	c, stop := ctx(cancel)
	defer stop()
	return status(r.fs.RemoveXattr(c, h, name))
}

func (r *rawFS) Open(cancel <-chan struct{}, in *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	r.count("OPEN")
	h, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return st
	}
	c, stop := ctx(cancel)
	defer stop()
	if err := r.fs.Open(c, h, int(in.Flags)); err != nil {
		return status(err)
	}
	return fuse.Status(syscall.ENOSYS)
}

func (r *rawFS) Read(cancel <-chan struct{}, in *fuse.ReadIn, buf []byte) (fuse.ReadResult, fuse.Status) {
	r.count("READ")
	h, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return nil, st
	}
	c, stop := ctx(cancel)
	defer stop()
	b, err := r.fs.Read(c, h, int64(in.Offset), len(buf))
	if err != nil {
		return nil, status(err)
	}
	return fuse.ReadResultData(b), fuse.OK
}

func (r *rawFS) Write(cancel <-chan struct{}, in *fuse.WriteIn, data []byte) (uint32, fuse.Status) {
	r.count("WRITE")
	h, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return 0, st
	}
	c, stop := ctx(cancel)
	defer stop()
	if in.WriteFlags&fuse.WRITE_KILL_SUIDGID != 0 {
		cur, err := r.fs.GetAttr(c, h)
		if err != nil {
			return 0, status(err)
		}
		if cur.Mode&0o6000 != 0 {
			m := cur.Mode &^ 0o6000
			if _, err := r.fs.SetAttr(c, h, merged.SetAttr{Mode: &m}); err != nil {
				return 0, status(err)
			}
		}
	}
	n, err := r.fs.Write(c, h, int64(in.Offset), data)
	return uint32(n), status(err)
}

func (r *rawFS) Release(<-chan struct{}, *fuse.ReleaseIn) { r.count("RELEASE") }

func (r *rawFS) Flush(<-chan struct{}, *fuse.FlushIn) fuse.Status {
	r.count("FLUSH")
	return fuse.Status(syscall.ENOSYS)
}

func (r *rawFS) Fsync(cancel <-chan struct{}, in *fuse.FsyncIn) fuse.Status {
	r.count("FSYNC")
	c, stop := ctx(cancel)
	defer stop()
	return status(r.fs.Sync(c))
}

func (r *rawFS) FsyncDir(cancel <-chan struct{}, in *fuse.FsyncIn) fuse.Status {
	r.count("FSYNCDIR")
	return r.Fsync(cancel, in)
}

type dirSnap struct {
	ino       uint64
	parentIno uint64
	entries   []merged.DirEntry
}

func (r *rawFS) OpenDir(cancel <-chan struct{}, in *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	r.count("OPENDIR")
	h, st := r.handle(in.NodeId)
	if st != fuse.OK {
		return st
	}
	c, stop := ctx(cancel)
	defer stop()
	es, err := r.fs.ReadDir(c, h)
	if err != nil {
		return status(err)
	}
	ino := uint64(rootNode)
	if in.NodeId != rootNode {
		ino = in.NodeId - nodeShift
	}
	fh := r.nextDir.Add(1)
	r.dirs.Store(fh, &dirSnap{ino: ino, parentIno: ino, entries: es})
	out.Fh = fh
	return fuse.OK
}

func (r *rawFS) ReadDir(_ <-chan struct{}, in *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	r.count("READDIR")
	v, ok := r.dirs.Load(in.Fh)
	if !ok {
		return fuse.Status(syscall.EBADF)
	}
	snap := v.(*dirSnap)
	for i := int(in.Offset); i < len(snap.entries)+2; i++ {
		var e fuse.DirEntry
		switch i {
		case 0:
			e = fuse.DirEntry{Name: ".", Mode: syscall.S_IFDIR, Ino: snap.ino}
		case 1:
			e = fuse.DirEntry{Name: "..", Mode: syscall.S_IFDIR, Ino: snap.parentIno}
		default:
			d := snap.entries[i-2]
			e = fuse.DirEntry{Name: d.Name, Mode: typeBits(d.Kind), Ino: d.FileID}
		}
		e.Off = uint64(i + 1)
		if !out.AddDirEntry(e) {
			break
		}
	}
	return fuse.OK
}

func (r *rawFS) ReadDirPlus(<-chan struct{}, *fuse.ReadIn, *fuse.DirEntryList) fuse.Status {
	return fuse.Status(syscall.ENOSYS)
}

func (r *rawFS) ReleaseDir(in *fuse.ReleaseIn) { r.dirs.Delete(in.Fh) }

func (r *rawFS) StatFs(_ <-chan struct{}, _ *fuse.InHeader, out *fuse.StatfsOut) fuse.Status {
	out.Bsize = 4096
	out.NameLen = 255
	out.Frsize = 4096
	return fuse.OK
}

func (r *rawFS) count(op string) {
	v, _ := r.stats.LoadOrStore(op, new(atomic.Uint64))
	v.(*atomic.Uint64).Add(1)
}

func (r *rawFS) requests() map[string]uint64 {
	out := map[string]uint64{}
	r.stats.Range(func(k, v any) bool {
		out[k.(string)] = v.(*atomic.Uint64).Load()
		return true
	})
	return out
}
