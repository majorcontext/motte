//go:build linux

package repos

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"sync"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/attach"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/vfs/lower"
)

const (
	rootID     = 1
	firstOwner = 2
	treeMask   = 1<<lower.TreeShift - 1
	// syntheticIno keeps the inode numbers of the synthetic directories away from the hashed ones of the trees.
	syntheticIno = 1 << 63
)

// rawFS serves the file system through the raw FUSE protocol with node ids that another process can continue. An id is
// the number of a tree above lower.TreeShift and the id of the bridge of that tree below it. Tree 0 is synthetic: the
// root and the owners.
type rawFS struct {
	fuse.RawFileSystem
	f *FS

	mu     sync.Mutex
	owners []string
	index  map[string]uint64
}

// Raw returns the file system for a server that a takeover can move.
func (f *FS) Raw() fuse.RawFileSystem { return newRaw(f) }

func newRaw(f *FS) *rawFS {
	return &rawFS{RawFileSystem: fuse.NewDefaultRawFileSystem(), f: f, index: map[string]uint64{}}
}

func (r *rawFS) String() string { return "motte-repos" }

func (r *rawFS) SetDebug(bool) {}

func (r *rawFS) tree(id uint64) *tree {
	n := id >> lower.TreeShift
	r.f.mu.Lock()
	defer r.f.mu.Unlock()
	if n == 0 || n > uint64(len(r.f.trees)) {
		return nil
	}
	return r.f.trees[n-1]
}

func (r *rawFS) owner(id uint64) (string, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if id < firstOwner || id-firstOwner >= uint64(len(r.owners)) {
		return "", false
	}
	return r.owners[id-firstOwner], true
}

func (r *rawFS) synthetic(id uint64) bool {
	_, ok := r.owner(id)
	return ok || id == rootID
}

func (r *rawFS) fillDir(id uint64, a *fuse.Attr) {
	r.f.dirAttr(a)
	a.Ino = syntheticIno | id
}

// at returns the bridge that serves the object of a request, and leaves in the request the id that the bridge knows.
// It returns no bridge and OK for a synthetic directory.
func (r *rawFS) at(cancel <-chan struct{}, h *fuse.InHeader) (*lower.TreeBridge, fuse.Status) {
	if h.NodeId>>lower.TreeShift == 0 {
		if !r.synthetic(h.NodeId) {
			return nil, fuse.Status(syscall.ESTALE)
		}
		return nil, fuse.OK
	}
	t := r.tree(h.NodeId)
	if t == nil {
		return nil, fuse.Status(syscall.ESTALE)
	}
	b, errno := t.open(&fuse.Context{Caller: h.Caller, Cancel: cancel})
	if errno != 0 {
		return nil, fuse.Status(errno)
	}
	h.NodeId &= treeMask
	return b, fuse.OK
}

func (r *rawFS) Lookup(cancel <-chan struct{}, h *fuse.InHeader, name string, out *fuse.EntryOut) fuse.Status {
	if h.NodeId>>lower.TreeShift != 0 {
		b, st := r.at(cancel, h)
		if b == nil {
			return st
		}
		return b.Lookup(cancel, h, name, out)
	}
	errno := r.lookup(&fuse.Context{Caller: h.Caller, Cancel: cancel}, h.NodeId, name, out)
	if errno == syscall.ENOENT {
		*out = fuse.EntryOut{}
		out.SetEntryTimeout(ttl)
		return fuse.OK
	}
	return fuse.Status(errno)
}

func (r *rawFS) lookup(ctx context.Context, parent uint64, name string, out *fuse.EntryOut) syscall.Errno {
	if parent == rootID {
		return r.lookupOwner(name, out)
	}
	owner, ok := r.owner(parent)
	if !ok {
		return syscall.ESTALE
	}
	e, errno := r.f.await(ctx, owner+"/"+name)
	if errno != 0 {
		return errno
	}
	b, errno := e.tree.open(ctx)
	if errno != 0 {
		return errno
	}
	b.Root(out)
	return 0
}

func (r *rawFS) lookupOwner(name string, out *fuse.EntryOut) syscall.Errno {
	if !validOwner(name) {
		return syscall.ENOENT
	}
	r.mu.Lock()
	id, ok := r.index[name]
	if !ok {
		if len(r.owners) >= r.f.cfg.MaxOwners {
			r.mu.Unlock()
			return syscall.ENOSPC
		}
		id = firstOwner + uint64(len(r.owners))
		r.owners, r.index[name] = append(r.owners, name), id
	}
	r.mu.Unlock()
	out.NodeId = id
	r.fillDir(id, &out.Attr)
	out.SetEntryTimeout(ttl)
	out.SetAttrTimeout(ttl)
	return 0
}

func (r *rawFS) Forget(uint64, uint64) {}

func (r *rawFS) GetAttr(cancel <-chan struct{}, in *fuse.GetAttrIn, out *fuse.AttrOut) fuse.Status {
	id := in.NodeId
	b, st := r.at(cancel, &in.InHeader)
	if b != nil {
		return b.GetAttr(cancel, in, out)
	}
	if st.Ok() {
		r.fillDir(id, &out.Attr)
		out.SetTimeout(ttl)
	}
	return st
}

func (r *rawFS) Readlink(cancel <-chan struct{}, h *fuse.InHeader) ([]byte, fuse.Status) {
	b, st := r.at(cancel, h)
	if b != nil {
		return b.Readlink(cancel, h)
	}
	return nil, or(st, syscall.EINVAL)
}

// or is the answer errno of a synthetic directory, or the failure to find the object.
func or(st fuse.Status, errno syscall.Errno) fuse.Status {
	if !st.Ok() {
		return st
	}
	return fuse.Status(errno)
}

func (r *rawFS) StatFs(cancel <-chan struct{}, h *fuse.InHeader, out *fuse.StatfsOut) fuse.Status {
	b, st := r.at(cancel, h)
	if b != nil {
		return b.StatFs(cancel, h, out)
	}
	out.Bsize, out.Frsize, out.NameLen = 4096, 4096, 255
	return st
}

func (r *rawFS) GetXAttr(cancel <-chan struct{}, h *fuse.InHeader, attr string, dest []byte) (uint32, fuse.Status) {
	b, st := r.at(cancel, h)
	if b != nil {
		return b.GetXAttr(cancel, h, attr, dest)
	}
	return 0, or(st, syscall.Errno(fuse.ENOATTR))
}

func (r *rawFS) ListXAttr(cancel <-chan struct{}, h *fuse.InHeader, dest []byte) (uint32, fuse.Status) {
	b, st := r.at(cancel, h)
	if b != nil {
		return b.ListXAttr(cancel, h, dest)
	}
	return 0, st
}

func (r *rawFS) Open(cancel <-chan struct{}, in *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	b, st := r.at(cancel, &in.InHeader)
	if b != nil {
		return b.Open(cancel, in, out)
	}
	return or(st, syscall.EISDIR)
}

func (r *rawFS) Read(cancel <-chan struct{}, in *fuse.ReadIn, buf []byte) (fuse.ReadResult, fuse.Status) {
	b, st := r.at(cancel, &in.InHeader)
	if b != nil {
		return b.Read(cancel, in, buf)
	}
	return nil, or(st, syscall.EISDIR)
}

func (r *rawFS) Lseek(cancel <-chan struct{}, in *fuse.LseekIn, out *fuse.LseekOut) fuse.Status {
	b, st := r.at(cancel, &in.InHeader)
	if b != nil {
		return b.Lseek(cancel, in, out)
	}
	return or(st, syscall.ENOTSUP)
}

func (r *rawFS) Release(cancel <-chan struct{}, in *fuse.ReleaseIn) {
	if t := r.tree(in.NodeId); t != nil {
		in.NodeId &= treeMask
		if b, ok := t.release(in.Fh, in.NodeId); ok {
			b.Release(cancel, in)
		}
	}
}

func (r *rawFS) Flush(cancel <-chan struct{}, in *fuse.FlushIn) fuse.Status {
	return fuse.Status(syscall.ENOSYS)
}

func (r *rawFS) Fsync(cancel <-chan struct{}, in *fuse.FsyncIn) fuse.Status { return fuse.OK }

func (r *rawFS) FsyncDir(cancel <-chan struct{}, in *fuse.FsyncIn) fuse.Status { return fuse.OK }

func (r *rawFS) Ioctl(cancel <-chan struct{}, in *fuse.IoctlIn, inbuf []byte, out *fuse.IoctlOut, outbuf []byte) fuse.Status {
	return fuse.Status(syscall.ENOTTY)
}

func (r *rawFS) OpenDir(cancel <-chan struct{}, in *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	b, st := r.at(cancel, &in.InHeader)
	if b != nil {
		return b.OpenDir(cancel, in, out)
	}
	return st
}

func (r *rawFS) ReadDir(cancel <-chan struct{}, in *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	b, st := r.at(cancel, &in.InHeader)
	if b != nil {
		return b.ReadDir(cancel, in, out)
	}
	return or(st, syscall.ENOTSUP)
}

func (r *rawFS) ReadDirPlus(cancel <-chan struct{}, in *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	b, st := r.at(cancel, &in.InHeader)
	if b != nil {
		return b.ReadDirPlus(cancel, in, out)
	}
	return or(st, syscall.ENOTSUP)
}

func (r *rawFS) ReleaseDir(in *fuse.ReleaseIn) {
	if t := r.tree(in.NodeId); t != nil {
		if b := t.opened(); b != nil {
			in.NodeId &= treeMask
			b.ReleaseDir(in)
		}
	}
}

func (r *rawFS) OnUnmount() {
	r.f.mu.Lock()
	trees := r.f.trees
	r.f.mu.Unlock()
	for _, t := range trees {
		if b := t.opened(); b != nil {
			b.OnUnmount()
		}
	}
}

// Every change answers EROFS, as in the tree of one repository.

func (r *rawFS) SetAttr(<-chan struct{}, *fuse.SetAttrIn, *fuse.AttrOut) fuse.Status {
	return fuse.EROFS
}

func (r *rawFS) Mkdir(<-chan struct{}, *fuse.MkdirIn, string, *fuse.EntryOut) fuse.Status {
	return fuse.EROFS
}

func (r *rawFS) Mknod(<-chan struct{}, *fuse.MknodIn, string, *fuse.EntryOut) fuse.Status {
	return fuse.EROFS
}

func (r *rawFS) Unlink(<-chan struct{}, *fuse.InHeader, string) fuse.Status { return fuse.EROFS }

func (r *rawFS) Rmdir(<-chan struct{}, *fuse.InHeader, string) fuse.Status { return fuse.EROFS }

func (r *rawFS) Rename(<-chan struct{}, *fuse.RenameIn, string, string) fuse.Status {
	return fuse.EROFS
}

func (r *rawFS) Link(<-chan struct{}, *fuse.LinkIn, string, *fuse.EntryOut) fuse.Status {
	return fuse.EROFS
}

func (r *rawFS) Symlink(<-chan struct{}, *fuse.InHeader, string, string, *fuse.EntryOut) fuse.Status {
	return fuse.EROFS
}

func (r *rawFS) Create(<-chan struct{}, *fuse.CreateIn, string, *fuse.CreateOut) fuse.Status {
	return fuse.EROFS
}

func (r *rawFS) Write(<-chan struct{}, *fuse.WriteIn, []byte) (uint32, fuse.Status) {
	return 0, fuse.EROFS
}

func (r *rawFS) Fallocate(<-chan struct{}, *fuse.FallocateIn) fuse.Status { return fuse.EROFS }

func (r *rawFS) SetXAttr(<-chan struct{}, *fuse.SetXAttrIn, string, []byte) fuse.Status {
	return fuse.EROFS
}

func (r *rawFS) RemoveXAttr(<-chan struct{}, *fuse.InHeader, string) fuse.Status { return fuse.EROFS }

type savedName struct {
	Name   string        `json:"name"`
	Status attach.Status `json:"status"`
	// The rest is set when Status is ready. Number is the number of the tree, and Bytes the length of its state.
	Number uint64 `json:"number,omitempty"`
	WS     string `json:"ws,omitempty"`
	Epoch  uint64 `json:"epoch,omitempty"`
	Repo   string `json:"repo,omitempty"`
	Commit string `json:"commit,omitempty"`
	Bytes  int    `json:"bytes,omitempty"`
}

type savedFS struct {
	Profile fuse.Profile `json:"profile"`
	Owners  []string     `json:"owners"`
	Names   []savedName  `json:"names"`
}

// CheckMove refuses nothing: the size of the state is known only after the drain.
func (r *rawFS) CheckMove() error { return nil }

func (r *rawFS) Moved() {}

// MoveState returns the state of the mount: the length of a JSON head, the head, and the states of the trees in the
// order of the names. It waits for the attaches that run a call, because the answer of a call belongs in the state, and
// fails with the cause of ctx when ctx ends before the state is complete.
func (r *rawFS) MoveState(ctx context.Context, prof fuse.Profile) ([]byte, error) {
	if err := r.f.settle(ctx); err != nil {
		return nil, err
	}
	s := savedFS{Profile: prof, Owners: r.owners}
	var states []byte
	r.f.mu.Lock()
	trees := make([]*tree, 0, len(r.f.trees))
	for name, e := range r.f.names {
		switch {
		case e.status == "":
		case e.tree != nil:
			trees = append(trees, e.tree)
		default:
			s.Names = append(s.Names, savedName{Name: name, Status: e.status})
		}
	}
	r.f.mu.Unlock()
	for _, t := range trees {
		b, err := t.marshal(ctx)
		if err != nil {
			return nil, err
		}
		c := t.claims
		s.Names = append(s.Names, savedName{Name: c.Name, Status: attach.Ready, Number: t.number, WS: c.WS, Epoch: c.Epoch, Repo: c.Repo, Commit: c.Commit, Bytes: len(b)})
		if states = append(states, b...); len(states) > lower.MaxTreeState {
			return nil, fmt.Errorf("%w: %d repositories", lower.ErrHandoffTooLarge, len(trees))
		}
	}
	head, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	out := append(binary.AppendUvarint(nil, uint64(len(head))), head...)
	if out = append(out, states...); len(out) > lower.MaxTreeState {
		return nil, fmt.Errorf("%w: %d repositories", lower.ErrHandoffTooLarge, len(trees))
	}
	if ctx.Err() != nil {
		return nil, context.Cause(ctx)
	}
	return out, nil
}

// restore makes an empty file system continue the one that the state was taken from. It opens no repository, and stops
// with the cause of ctx when ctx ends.
func (r *rawFS) restore(ctx context.Context, state []byte) (fuse.Profile, error) {
	bad := func(format string, a ...any) (fuse.Profile, error) {
		return fuse.Profile{}, fmt.Errorf("%w: %s", lower.ErrHandoffState, fmt.Sprintf(format, a...))
	}
	n, w := binary.Uvarint(state)
	if w <= 0 || n > uint64(len(state)-w) {
		return bad("the repos volume has no head")
	}
	rest := state[w+int(n):]
	var s savedFS
	if err := json.Unmarshal(state[w:w+int(n)], &s); err != nil {
		return bad("%v", err)
	}
	for i, o := range s.Owners {
		if _, dup := r.index[o]; dup || !validOwner(o) {
			return bad("the owner %q", o)
		}
		r.index[o] = firstOwner + uint64(i)
	}
	r.owners = s.Owners
	f, trees := r.f, make([]*tree, len(s.Names))
	total := uint64(0)
	for _, sn := range s.Names {
		if ctx.Err() != nil {
			return fuse.Profile{}, context.Cause(ctx)
		}
		errno, final := finalErrno[sn.Status]
		if !final || f.names[sn.Name] != nil || !attach.ValidName(sn.Name) {
			return bad("the name %q with the status %q", sn.Name, sn.Status)
		}
		e := &entry{done: make(chan struct{}), errno: errno, status: sn.Status}
		close(e.done)
		f.names[sn.Name] = e
		if sn.Status != attach.Ready {
			continue
		}
		total++
		if sn.Number == 0 || sn.Number > uint64(len(trees)) || sn.Number > lower.MaxTrees || trees[sn.Number-1] != nil || sn.Bytes < 0 || sn.Bytes > len(rest) || sn.WS == "" || sn.Epoch == 0 || sn.Repo == "" {
			return bad("the repository %q with the number %d and %d bytes", sn.Name, sn.Number, sn.Bytes)
		}
		ts, err := lower.ParseTreeState(ctx, rest[:sn.Bytes])
		if err != nil {
			return fuse.Profile{}, fmt.Errorf("the repository %q: %w", sn.Name, err)
		}
		rest = rest[sn.Bytes:]
		e.tree = &tree{f: f, number: sn.Number, state: ts,
			claims: grant.Claims{Scope: grant.ScopeAttach, WS: sn.WS, Epoch: sn.Epoch, Repo: sn.Repo, Commit: sn.Commit, Name: sn.Name}}
		trees[sn.Number-1] = e.tree
	}
	if len(rest) != 0 {
		return bad("%d trailing bytes", len(rest))
	}
	for i, t := range trees[:total] {
		if t == nil {
			return bad("no repository has the number %d", i+1)
		}
	}
	f.trees = trees[:total]
	if ctx.Err() != nil {
		return fuse.Profile{}, context.Cause(ctx)
	}
	return s.Profile, nil
}
