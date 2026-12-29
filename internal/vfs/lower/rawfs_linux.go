//go:build linux

package lower

import (
	"context"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/nodeid"
	"go.majorcontext.com/motte/internal/vfs/store"
)

const (
	entryOutBytes = 128
	direntBytes   = 24
)

// rawFS serves the lower layer through the raw FUSE protocol. Node ids come from a nodeid.Table, so an id is a
// position in the tree and an id that was never issued is an error, not a panic.
type rawFS struct {
	fuse.RawFileSystem
	v   *VFS
	ttl time.Duration
	tbl *nodeid.Table
	// tag is the number of the tree in the high bits of every id that the bridge gives out, or 0 for a mount of one
	// tree. A request carries the id without it.
	tag uint64

	dirs sync.Map

	mu         sync.Mutex
	files      map[uint64]*openFile
	dirHandles map[uint64]*dirHandle
	nextFh     uint64

	logf *nodeid.FileLog
	// moved is set when a handoff built the bridge, so that the table can name directories that it never showed.
	moved bool
}

type openFile struct {
	id uint64

	mu       sync.Mutex
	h        *fhandle
	restored bool
}

// open gives the handle of a restored file, which a handoff moved without its blob: the first use opens the blob again.
func (f *openFile) open(ctx context.Context, b *rawFS) *fhandle {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.h != nil || !f.restored {
		return f.h
	}
	nd, errno := b.resolve(ctx, f.id)
	if errno != 0 || nd.vw.isDir {
		return nil
	}
	bf, err := b.v.openBlob(ctx, nd.path, nd.vw.be)
	if err != nil {
		return nil
	}
	f.h = &fhandle{v: b.v, f: bf}
	return f.h
}

func (f *openFile) release(ctx context.Context) {
	f.mu.Lock()
	h := f.h
	f.h = nil
	f.mu.Unlock()
	if h != nil {
		h.Release(ctx)
	}
}

type dirInfo struct {
	slot    uint64
	sha     gitpack.SHA
	path    string
	gitlink bool
	// kinds records, for each entry of the tree once this bridge loaded it, whether the entry is a directory or a
	// gitlink (1) or another object (0), so that an id is judged without the tree after the cache dropped it.
	kinds atomic.Pointer[[]byte]
}

func newRawFS(v *VFS, ttl time.Duration, log nodeid.Log) *rawFS {
	b := &rawFS{RawFileSystem: fuse.NewDefaultRawFileSystem(), v: v, ttl: ttl, tbl: nodeid.NewTable(log), files: map[uint64]*openFile{}, dirHandles: map[uint64]*dirHandle{}}
	b.dirs.Store(nodeid.RootSlot, &dirInfo{slot: nodeid.RootSlot})
	return b
}

func (b *rawFS) String() string { return "motte-vfs" }

func (b *rawFS) SetDebug(bool) {}

func fctx(cancel <-chan struct{}, h *fuse.InHeader) *fuse.Context {
	return &fuse.Context{Caller: h.Caller, Cancel: cancel}
}

func (b *rawFS) dir(ctx context.Context, slot uint64) (*dirInfo, syscall.Errno) {
	d, ok := b.dirs.Load(slot)
	if !ok {
		return b.rebuildDir(ctx, slot)
	}
	return d.(*dirInfo), 0
}

// rebuildDir finds the directory with slot again from the node table that a handoff moved: the table gives the entry
// of the parent that the slot stands for, and the tree of the parent gives the object and the name. A bridge that no
// handoff built has no such table, so it knows only the directories that it showed itself. ESTALE means that the table
// names no such directory; a tree that cannot be read gives the error of the read, and a later request tries again.
func (b *rawFS) rebuildDir(ctx context.Context, slot uint64) (*dirInfo, syscall.Errno) {
	if !b.moved || slot < 2 {
		return nil, syscall.ESTALE
	}
	k, ok := b.tbl.Lookup(slot)
	if !ok {
		return nil, syscall.ESTALE
	}
	pd, errno := b.dir(ctx, k.Parent)
	if errno != 0 {
		return nil, errno
	}
	if pd.gitlink {
		return nil, syscall.ESTALE
	}
	if errno := b.v.awaitTrees(ctx); errno != 0 {
		return nil, errno
	}
	t, errno := b.dirTree(ctx, pd)
	if errno != 0 {
		return nil, errno
	}
	if t == nil || int(k.Index) >= len(t.Entries) || b.v.hides(t, int(k.Index)) {
		return nil, syscall.ESTALE
	}
	e := t.Entries[k.Index]
	if !e.IsDir() && !e.IsGitlink() {
		return nil, syscall.ESTALE
	}
	di, _ := b.dirs.LoadOrStore(slot, &dirInfo{slot: slot, sha: e.SHA, path: join(pd.path, e.Name), gitlink: !e.IsDir()})
	return di.(*dirInfo), 0
}

func (b *rawFS) dirTree(ctx context.Context, d *dirInfo) (*store.Tree, syscall.Errno) {
	switch {
	case d.slot == nodeid.RootSlot:
		return b.v.rootTree, 0
	case d.gitlink:
		return nil, 0
	}
	t, err := b.v.c.Tree(ctx, d.sha)
	if err != nil {
		return nil, ioErrno(ctx, err)
	}
	d.remember(t)
	return t, 0
}

func (d *dirInfo) remember(t *store.Tree) {
	if t == nil || d.kinds.Load() != nil {
		return
	}
	k := make([]byte, len(t.Entries))
	for i, e := range t.Entries {
		if e.IsDir() || e.IsGitlink() {
			k[i] = 1
		}
	}
	d.kinds.CompareAndSwap(nil, &k)
}

// issuedDir reports whether the directory with slot is one that this bridge shows or the node table of a handoff
// issued. It returns no dirInfo for a directory that only the table names, and never reads the store.
func (b *rawFS) issuedDir(slot uint64) (*dirInfo, bool) {
	if d, ok := b.dirs.Load(slot); ok {
		return d.(*dirInfo), true
	}
	if !b.moved || slot < 2 {
		return nil, false
	}
	_, ok := b.tbl.Lookup(slot)
	return nil, ok
}

// known reports whether id is one that this table issued, as far as this bridge knows the directory that holds it. It
// never reads the store: it uses the kinds that the bridge recorded when it loaded the tree of the parent, and accepts
// a file id under a parent whose tree it never loaded, which a bridge that did not issue the id can see.
func (b *rawFS) known(id uint64) syscall.Errno {
	ref, err := nodeid.Decode(nodeid.ID(id))
	if err != nil {
		return syscall.ESTALE
	}
	if ref.Dir {
		if _, ok := b.issuedDir(ref.Slot); !ok {
			return syscall.ESTALE
		}
		return 0
	}
	pd, ok := b.issuedDir(ref.Parent)
	if !ok || (pd != nil && pd.gitlink) {
		return syscall.ESTALE
	}
	if pd == nil {
		return 0
	}
	if pd.slot == nodeid.RootSlot {
		pd.remember(b.v.rootTree)
	} else if pd.kinds.Load() == nil {
		pd.remember(b.v.c.CachedTree(context.Background(), pd.sha))
	}
	k := pd.kinds.Load()
	if k == nil {
		return 0
	}
	if int(ref.Index) >= len(*k) || (*k)[ref.Index] != 0 {
		return syscall.ESTALE
	}
	return 0
}

type rawNode struct {
	path string
	vw   view
	dir  *dirInfo
}

func (b *rawFS) resolve(ctx context.Context, id uint64) (rawNode, syscall.Errno) {
	ref, err := nodeid.Decode(nodeid.ID(id))
	if err != nil {
		return rawNode{}, syscall.ESTALE
	}
	if ref.Dir {
		d, errno := b.dir(ctx, ref.Slot)
		if errno != 0 {
			return rawNode{}, errno
		}
		if d.slot != nodeid.RootSlot {
			if errno := b.v.awaitTrees(ctx); errno != 0 {
				return rawNode{}, errno
			}
		}
		t, errno := b.dirTree(ctx, d)
		if errno != 0 {
			return rawNode{}, errno
		}
		return rawNode{path: d.path, vw: view{isDir: true, baseTree: t}, dir: d}, 0
	}
	pd, errno := b.dir(ctx, ref.Parent)
	if errno != 0 {
		return rawNode{}, errno
	}
	if errno := b.v.awaitTrees(ctx); errno != 0 {
		return rawNode{}, errno
	}
	t, errno := b.dirTree(ctx, pd)
	if errno != 0 {
		return rawNode{}, errno
	}
	if t == nil || int(ref.Index) >= len(t.Entries) || b.v.hides(t, int(ref.Index)) {
		return rawNode{}, syscall.ESTALE
	}
	e := t.Entries[ref.Index]
	if e.IsDir() || e.IsGitlink() {
		return rawNode{}, syscall.ESTALE
	}
	return rawNode{path: join(pd.path, e.Name), vw: view{be: e, isLink: e.IsSymlink()}}, 0
}

// child gives the node of entry idx of the directory d, whose tree is t.
func (b *rawFS) child(ctx context.Context, d *dirInfo, t *store.Tree, idx int) (nodeid.ID, string, view, syscall.Errno) {
	e := t.Entries[idx]
	p := join(d.path, e.Name)
	vw := view{be: e, isDir: e.IsDir() || e.IsGitlink(), isLink: e.IsSymlink()}
	if e.IsDir() {
		ct, err := b.v.c.Tree(ctx, e.SHA)
		if err != nil {
			return 0, "", view{}, ioErrno(ctx, err)
		}
		vw.baseTree = ct
	}
	if idx > nodeid.MaxIndex {
		return 0, "", view{}, syscall.EIO
	}
	if !vw.isDir {
		id, err := nodeid.EntryID(d.slot, uint32(idx))
		if err != nil || !b.fits(id) {
			return 0, "", view{}, syscall.EIO
		}
		return id, p, vw, 0
	}
	slot, err := b.tbl.Slot(d.slot, uint32(idx))
	if err != nil {
		return 0, "", view{}, syscall.EIO
	}
	di, _ := b.dirs.LoadOrStore(slot, &dirInfo{slot: slot, sha: e.SHA, path: p, gitlink: !e.IsDir()})
	di.(*dirInfo).remember(vw.baseTree)
	id, err := nodeid.DirID(slot)
	if err != nil || !b.fits(id) {
		return 0, "", view{}, syscall.EIO
	}
	return id, p, vw, 0
}

func (b *rawFS) fillEntry(id nodeid.ID, p string, vw *view, out *fuse.EntryOut) {
	b.v.fillAttr(p, vw, &out.Attr)
	out.NodeId = b.tag | uint64(id)
	out.Ino = out.Attr.Ino
	out.Mode = out.Attr.Mode
	out.SetAttrTimeout(b.ttl)
	out.SetEntryTimeout(b.ttl)
}

func (b *rawFS) Lookup(cancel <-chan struct{}, h *fuse.InHeader, name string, out *fuse.EntryOut) fuse.Status {
	ctx, t := b.v.begin(fctx(cancel, h), opLookup)
	errno := b.lookup(ctx, t, h.NodeId, name, out)
	t.done(errno, 0)
	if errno == syscall.ENOENT {
		*out = fuse.EntryOut{}
		out.SetEntryTimeout(b.ttl)
		return fuse.OK
	}
	return fuse.Status(errno)
}

func (b *rawFS) lookup(ctx context.Context, t *opTimer, parent uint64, name string, out *fuse.EntryOut) syscall.Errno {
	pn, errno := b.resolve(ctx, parent)
	if errno != 0 {
		return errno
	}
	t.at(join(pn.path, name))
	if !pn.vw.isDir {
		return syscall.ENOTDIR
	}
	if pn.vw.baseTree == nil {
		return syscall.ENOENT
	}
	idx, ok := b.v.child(pn.vw.baseTree, name)
	if !ok {
		return syscall.ENOENT
	}
	id, p, vw, errno := b.child(ctx, pn.dir, pn.vw.baseTree, idx)
	if errno != 0 {
		return errno
	}
	b.fillEntry(id, p, &vw, out)
	return 0
}

func (b *rawFS) Forget(uint64, uint64) {}

func (b *rawFS) GetAttr(cancel <-chan struct{}, in *fuse.GetAttrIn, out *fuse.AttrOut) fuse.Status {
	ctx, t := b.v.begin(fctx(cancel, &in.InHeader), opGetattr)
	nd, errno := b.resolve(ctx, in.NodeId)
	if errno == 0 {
		t.at(nd.path)
		b.v.fillAttr(nd.path, &nd.vw, &out.Attr)
		if in.NodeId == uint64(nodeid.Root) && b.tag == 0 {
			out.Ino = 0
		}
		out.SetTimeout(b.ttl)
	}
	t.done(errno, 0)
	return fuse.Status(errno)
}

func (b *rawFS) Readlink(cancel <-chan struct{}, h *fuse.InHeader) ([]byte, fuse.Status) {
	ctx, t := b.v.begin(fctx(cancel, h), opReadlink)
	out, errno := b.readlink(ctx, h.NodeId)
	t.done(errno, 0)
	return out, fuse.Status(errno)
}

func (b *rawFS) readlink(ctx context.Context, id uint64) ([]byte, syscall.Errno) {
	nd, errno := b.resolve(ctx, id)
	if errno != 0 {
		return nil, errno
	}
	if !nd.vw.isLink {
		return nil, syscall.EINVAL
	}
	data, err := b.v.c.ReadBlob(ctx, nd.vw.be)
	if err != nil {
		return nil, ioErrno(ctx, err)
	}
	return data, 0
}

func (b *rawFS) StatFs(cancel <-chan struct{}, h *fuse.InHeader, out *fuse.StatfsOut) fuse.Status {
	if errno := b.known(h.NodeId); errno != 0 {
		return fuse.Status(errno)
	}
	return fuse.Status(b.v.statfs(fctx(cancel, h), out))
}

func (b *rawFS) Access(cancel <-chan struct{}, in *fuse.AccessIn) fuse.Status {
	ctx, t := b.v.begin(fctx(cancel, &in.InHeader), opGetattr)
	nd, errno := b.resolve(ctx, in.NodeId)
	t.done(errno, 0)
	if errno != 0 {
		return fuse.Status(errno)
	}
	var a fuse.Attr
	b.v.fillAttr(nd.path, &nd.vw, &a)
	if !hasAccess(in.Uid, in.Gid, a.Uid, a.Gid, a.Mode, in.Mask) {
		return fuse.EACCES
	}
	return fuse.OK
}

func hasAccess(callerUID, callerGID, fileUID, fileGID, perm, mask uint32) bool {
	mask &= 7
	if mask == 0 {
		return true
	}
	if callerUID == 0 {
		return mask&1 == 0 || perm&0o111 != 0 || perm&syscall.S_IFMT == syscall.S_IFDIR
	}
	bits := perm
	switch {
	case callerUID == fileUID:
		bits = perm >> 6
	case callerGID == fileGID:
		bits = perm >> 3
	}
	return bits&mask == mask
}

func (b *rawFS) GetXAttr(cancel <-chan struct{}, h *fuse.InHeader, attr string, dest []byte) (uint32, fuse.Status) {
	if errno := b.known(h.NodeId); errno != 0 {
		return 0, fuse.Status(errno)
	}
	return 0, fuse.ENOATTR
}

func (b *rawFS) ListXAttr(cancel <-chan struct{}, h *fuse.InHeader, dest []byte) (uint32, fuse.Status) {
	return 0, fuse.Status(b.known(h.NodeId))
}

func (b *rawFS) SetXAttr(cancel <-chan struct{}, in *fuse.SetXAttrIn, attr string, data []byte) fuse.Status {
	if errno := b.known(in.NodeId); errno != 0 {
		return fuse.Status(errno)
	}
	return fuse.ENOATTR
}

func (b *rawFS) RemoveXAttr(cancel <-chan struct{}, h *fuse.InHeader, attr string) fuse.Status {
	if errno := b.known(h.NodeId); errno != 0 {
		return fuse.Status(errno)
	}
	return fuse.ENOATTR
}

func (b *rawFS) Open(cancel <-chan struct{}, in *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	ctx, t := b.v.begin(fctx(cancel, &in.InHeader), opOpen)
	h, errno := b.open(ctx, t, in, out)
	if errno == 0 {
		b.mu.Lock()
		b.nextFh++
		out.Fh = b.nextFh
		b.files[out.Fh] = &openFile{h: h, id: in.NodeId}
		b.mu.Unlock()
	}
	t.done(errno, 0)
	return fuse.Status(errno)
}

func (b *rawFS) open(ctx context.Context, t *opTimer, in *fuse.OpenIn, out *fuse.OpenOut) (*fhandle, syscall.Errno) {
	v := b.v
	if in.Flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_TRUNC|syscall.O_APPEND|syscall.O_CREAT) != 0 {
		return nil, syscall.EROFS
	}
	if v.cfg.NoOpen {
		return nil, syscall.ENOSYS
	}
	nd, errno := b.resolve(ctx, in.NodeId)
	if errno != 0 {
		return nil, errno
	}
	t.at(nd.path)
	if nd.vw.isDir {
		return nil, syscall.EISDIR
	}
	bf, err := v.openBlob(ctx, nd.path, nd.vw.be)
	if err != nil {
		return nil, ioErrno(ctx, err)
	}
	out.OpenFlags = fuse.FOPEN_KEEP_CACHE
	return &fhandle{v: v, f: bf}, 0
}

func (b *rawFS) handle(ctx context.Context, fh, id uint64) *fhandle {
	if fh == 0 {
		return nil
	}
	b.mu.Lock()
	f := b.files[fh]
	b.mu.Unlock()
	if f == nil || f.id != id {
		return nil
	}
	return f.open(ctx, b)
}

func (b *rawFS) Read(cancel <-chan struct{}, in *fuse.ReadIn, buf []byte) (fuse.ReadResult, fuse.Status) {
	ctx := fctx(cancel, &in.InHeader)
	if h := b.handle(fctx(cancel, &in.InHeader), in.Fh, in.NodeId); h != nil {
		res, errno := h.Read(ctx, buf, int64(in.Offset))
		return res, fuse.Status(errno)
	}
	res, errno := b.readNoHandle(ctx, in.NodeId, buf, int64(in.Offset))
	return res, fuse.Status(errno)
}

func (b *rawFS) readNoHandle(ctx context.Context, id uint64, dest []byte, off int64) (res fuse.ReadResult, rerr syscall.Errno) {
	ctx, t := b.v.begin(ctx, opRead)
	defer func() { t.done(rerr, readSize(res)) }()
	nd, errno := b.resolve(ctx, id)
	if errno != 0 {
		return nil, errno
	}
	t.at(nd.path)
	if nd.vw.isDir {
		return nil, syscall.EISDIR
	}
	bf, err := b.v.openBlob(ctx, nd.path, nd.vw.be)
	if err != nil {
		return nil, ioErrno(ctx, err)
	}
	defer bf.Close()
	if off < 0 || off >= bf.N {
		return fuse.ReadResultData(nil), 0
	}
	return b.v.readBlobSpan(ctx, bf, dest, off)
}

func (b *rawFS) Release(cancel <-chan struct{}, in *fuse.ReleaseIn) {
	if in.Fh == 0 {
		return
	}
	b.mu.Lock()
	f := b.files[in.Fh]
	if f != nil && f.id == in.NodeId {
		delete(b.files, in.Fh)
	} else {
		f = nil
	}
	b.mu.Unlock()
	if f != nil {
		f.release(fctx(cancel, &in.InHeader))
	}
}

// OnUnmount releases the blobs of the handles that the kernel never released because the connection ended: a
// segment that a handle holds stays pinned in the shared cache until the handle closes.
func (b *rawFS) OnUnmount() {
	b.mu.Lock()
	files := b.files
	b.files = map[uint64]*openFile{}
	b.dirHandles = map[uint64]*dirHandle{}
	b.mu.Unlock()
	for _, f := range files {
		f.release(context.Background())
	}
}

func (b *rawFS) Flush(cancel <-chan struct{}, in *fuse.FlushIn) fuse.Status {
	b.mu.Lock()
	f := b.files[in.Fh]
	b.mu.Unlock()
	if in.Fh != 0 && f != nil && f.id == in.NodeId {
		_, t := b.v.begin(fctx(cancel, &in.InHeader), opFlush)
		t.done(0, 0)
		return fuse.Status(syscall.ENOSYS)
	}
	return fuse.Status(b.known(in.NodeId))
}

func (b *rawFS) Fsync(cancel <-chan struct{}, in *fuse.FsyncIn) fuse.Status {
	return fuse.Status(b.known(in.NodeId))
}

func (b *rawFS) FsyncDir(cancel <-chan struct{}, in *fuse.FsyncIn) fuse.Status {
	return fuse.Status(b.known(in.NodeId))
}

func (b *rawFS) Lseek(cancel <-chan struct{}, in *fuse.LseekIn, out *fuse.LseekOut) fuse.Status {
	if h := b.handle(fctx(cancel, &in.InHeader), in.Fh, in.NodeId); h != nil {
		off, errno := h.Lseek(fctx(cancel, &in.InHeader), in.Offset, in.Whence)
		out.Offset = off
		return fuse.Status(errno)
	}
	ctx, t := b.v.begin(fctx(cancel, &in.InHeader), opGetattr)
	nd, errno := b.resolve(ctx, in.NodeId)
	t.done(errno, 0)
	if errno != 0 {
		return fuse.Status(errno)
	}
	var a fuse.Attr
	b.v.fillAttr(nd.path, &nd.vw, &a)
	switch in.Whence {
	case unix.SEEK_DATA:
		if in.Offset >= a.Size {
			return fuse.Status(syscall.ENXIO)
		}
		out.Offset = in.Offset
		return fuse.OK
	case unix.SEEK_HOLE:
		if in.Offset > a.Size {
			return fuse.Status(syscall.ENXIO)
		}
		out.Offset = a.Size
		return fuse.OK
	}
	return fuse.ENOTSUP
}

func (b *rawFS) Mknod(cancel <-chan struct{}, in *fuse.MknodIn, name string, out *fuse.EntryOut) fuse.Status {
	return b.notSupported(in.NodeId)
}

func (b *rawFS) Link(cancel <-chan struct{}, in *fuse.LinkIn, name string, out *fuse.EntryOut) fuse.Status {
	return b.notSupported(in.NodeId)
}

func (b *rawFS) CopyFileRange(cancel <-chan struct{}, in *fuse.CopyFileRangeIn) (uint32, fuse.Status) {
	return 0, b.notSupported(in.NodeId)
}

func (b *rawFS) GetLk(cancel <-chan struct{}, in *fuse.LkIn, out *fuse.LkOut) fuse.Status {
	return b.notSupported(in.NodeId)
}

func (b *rawFS) SetLk(cancel <-chan struct{}, in *fuse.LkIn) fuse.Status {
	return b.notSupported(in.NodeId)
}

func (b *rawFS) SetLkw(cancel <-chan struct{}, in *fuse.LkIn) fuse.Status {
	return b.notSupported(in.NodeId)
}

func (b *rawFS) Ioctl(cancel <-chan struct{}, in *fuse.IoctlIn, inbuf []byte, out *fuse.IoctlOut, outbuf []byte) fuse.Status {
	if errno := b.known(in.NodeId); errno != 0 {
		return fuse.Status(errno)
	}
	return fuse.Status(syscall.ENOTTY)
}

func (b *rawFS) notSupported(id uint64) fuse.Status {
	if errno := b.known(id); errno != 0 {
		return fuse.Status(errno)
	}
	return fuse.ENOTSUP
}

func (b *rawFS) erofs(ctx context.Context, op opKind, id uint64) fuse.Status {
	if errno := b.known(id); errno != 0 {
		return fuse.Status(errno)
	}
	return fuse.Status(b.v.erofs(ctx, op))
}

func (b *rawFS) Mkdir(cancel <-chan struct{}, in *fuse.MkdirIn, name string, out *fuse.EntryOut) fuse.Status {
	return b.erofs(fctx(cancel, &in.InHeader), opMkdir, in.NodeId)
}

func (b *rawFS) Symlink(cancel <-chan struct{}, h *fuse.InHeader, target, name string, out *fuse.EntryOut) fuse.Status {
	return b.erofs(fctx(cancel, h), opSymlink, h.NodeId)
}

func (b *rawFS) Create(cancel <-chan struct{}, in *fuse.CreateIn, name string, out *fuse.CreateOut) fuse.Status {
	return b.erofs(fctx(cancel, &in.InHeader), opCreate, in.NodeId)
}

func (b *rawFS) Unlink(cancel <-chan struct{}, h *fuse.InHeader, name string) fuse.Status {
	return b.erofs(fctx(cancel, h), opUnlink, h.NodeId)
}

func (b *rawFS) Rmdir(cancel <-chan struct{}, h *fuse.InHeader, name string) fuse.Status {
	return b.erofs(fctx(cancel, h), opRmdir, h.NodeId)
}

func (b *rawFS) Rename(cancel <-chan struct{}, in *fuse.RenameIn, oldName, newName string) fuse.Status {
	return b.erofs(fctx(cancel, &in.InHeader), opRename, in.NodeId)
}

func (b *rawFS) SetAttr(cancel <-chan struct{}, in *fuse.SetAttrIn, out *fuse.AttrOut) fuse.Status {
	return b.erofs(fctx(cancel, &in.InHeader), opSetattr, in.NodeId)
}

func (b *rawFS) Write(cancel <-chan struct{}, in *fuse.WriteIn, data []byte) (uint32, fuse.Status) {
	return 0, b.erofs(fctx(cancel, &in.InHeader), opWrite, in.NodeId)
}

func (b *rawFS) Fallocate(cancel <-chan struct{}, in *fuse.FallocateIn) fuse.Status {
	return b.erofs(fctx(cancel, &in.InHeader), opAllocate, in.NodeId)
}
