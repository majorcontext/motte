//go:build linux

package lower

import (
	"context"
	"sort"
	"sync"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/internal/vfs/nodeid"
	"go.majorcontext.com/motte/internal/vfs/store"
)

// dirHandle is an open directory. The listing never changes, so a request at any cookie, such as the repeat of a request
// after an interrupt, reads from that position.
type dirHandle struct {
	mu        sync.Mutex
	id        uint64
	loaded    bool
	dir       *dirInfo
	tree      *store.Tree
	listing   []fuse.DirEntry
	idx       int
	dirOffset uint64

	overflow      fuse.DirEntry
	hasOverflow   bool
	overflowErrno syscall.Errno
}

func (b *rawFS) OpenDir(cancel <-chan struct{}, in *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	if errno := b.known(in.NodeId); errno != 0 {
		return fuse.Status(errno)
	}
	b.mu.Lock()
	b.nextFh++
	out.Fh = b.nextFh
	b.dirHandles[out.Fh] = &dirHandle{id: in.NodeId}
	b.mu.Unlock()
	return fuse.OK
}

func (b *rawFS) ReleaseDir(in *fuse.ReleaseIn) {
	b.mu.Lock()
	if h := b.dirHandles[in.Fh]; h != nil && h.id == in.NodeId {
		delete(b.dirHandles, in.Fh)
	}
	b.mu.Unlock()
}

func (b *rawFS) ReadDir(cancel <-chan struct{}, in *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	return b.readDir(cancel, in, out, false)
}

func (b *rawFS) ReadDirPlus(cancel <-chan struct{}, in *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	return b.readDir(cancel, in, out, true)
}

func (h *dirHandle) load(ctx context.Context, b *rawFS) syscall.Errno {
	if h.loaded {
		return 0
	}
	ctx, t := b.v.begin(ctx, opReaddir)
	nd, errno := b.resolve(ctx, h.id)
	if errno == 0 {
		t.at(nd.path)
		if !nd.vw.isDir {
			errno = syscall.ENOTDIR
		} else {
			h.dir, h.tree = nd.dir, nd.vw.baseTree
			h.listing = listDir(b.v, nd.path, &nd.vw)
			h.loaded = true
		}
	}
	t.done(errno, 0)
	return errno
}

func (h *dirHandle) next() *fuse.DirEntry {
	if h.idx >= len(h.listing) {
		return nil
	}
	e := h.listing[h.idx]
	h.idx++
	return &e
}

func (b *rawFS) readDir(cancel <-chan struct{}, in *fuse.ReadIn, out *fuse.DirEntryList, plus bool) fuse.Status {
	b.mu.Lock()
	h := b.dirHandles[in.Fh]
	b.mu.Unlock()
	if h == nil || h.id != in.NodeId {
		if errno := b.known(in.NodeId); errno != 0 {
			return fuse.Status(errno)
		}
		h = &dirHandle{id: in.NodeId}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	ctx := fctx(cancel, &in.InHeader)

	getdent := func() (*fuse.DirEntry, syscall.Errno) {
		if errno := h.load(ctx, b); errno != 0 {
			return nil, errno
		}
		return h.next(), 0
	}
	if in.Offset != h.dirOffset {
		if errno := h.load(ctx, b); errno != 0 {
			return fuse.Status(errno)
		}
		if h.tree == nil && in.Offset > 0 || h.tree != nil && in.Offset > uint64(len(h.tree.Entries)) {
			return fuse.Status(syscall.EINVAL)
		}
		h.idx = sort.Search(len(h.listing), func(i int) bool { return h.listing[i].Off > in.Offset })
		h.dirOffset = in.Offset
		h.overflowErrno = 0
		h.hasOverflow = false
	}
	defer func() { h.dirOffset = out.Offset }()
	if plus && h.load(ctx, b) == 0 {
		b.prime(h, int(in.Size))
	}

	first := true
	for {
		var de *fuse.DirEntry
		var errno syscall.Errno
		if h.hasOverflow {
			h.hasOverflow = false
			if h.overflowErrno != 0 {
				return fuse.Status(h.overflowErrno)
			}
			de = &h.overflow
		} else {
			de, errno = getdent()
			if errno != 0 {
				if first {
					return fuse.Status(errno)
				}
				h.hasOverflow = true
				h.overflowErrno = errno
				return fuse.OK
			}
		}
		if de == nil {
			break
		}
		first = false
		if de.Off == 0 {
			de.Off = out.Offset + 1
		}
		if !plus {
			if !out.AddDirEntry(*de) {
				h.overflow = *de
				h.hasOverflow = true
				return fuse.OK
			}
			continue
		}
		eo := out.AddDirLookupEntry(*de)
		if eo == nil {
			h.overflow = *de
			h.hasOverflow = true
			return fuse.OK
		}
		b.plusEntry(ctx, h, de, eo, out)
	}
	return fuse.OK
}

func (b *rawFS) plusEntry(ctx context.Context, h *dirHandle, de *fuse.DirEntry, eo *fuse.EntryOut, out *fuse.DirEntryList) {
	idx := int(de.Off) - 1
	if h.tree == nil || idx < 0 || idx >= len(h.tree.Entries) || h.tree.Entries[idx].Name != de.Name {
		eo.SetEntryTimeout(b.ttl)
		return
	}
	id, p, vw, errno := b.child(ctx, h.dir, h.tree, idx)
	if errno != 0 {
		eo.SetEntryTimeout(b.ttl)
		return
	}
	b.fillEntry(id, p, &vw, eo)
	if de.Mode&syscall.S_IFMT != vw.kindMode() {
		out.FixMode(vw.kindMode())
	}
}

// prime gives a slot to every directory that the reply can hold, with one log append.
func (b *rawFS) prime(h *dirHandle, size int) {
	n := size/(entryOutBytes+direntBytes+8) + 1
	var keys []nodeid.Key
	start := h.idx
	if h.hasOverflow {
		start--
	}
	for i := start; i < len(h.listing) && i < start+n; i++ {
		idx := h.listing[i].Off - 1
		if e := h.tree.Entries[idx]; e.IsDir() || e.IsGitlink() {
			keys = append(keys, nodeid.Key{Parent: h.dir.slot, Index: uint32(idx)})
		}
	}
	if len(keys) > 0 {
		_ = b.tbl.Slots(keys, make([]uint64, len(keys)))
	}
}
