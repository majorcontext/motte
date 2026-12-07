package merged

import (
	"context"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/vfs/lower"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

// Options configures Open. Base, Disk, Dir and Boot are required.
type Options struct {
	Base *lower.VFS
	Disk upperstore.Disk
	// Dir is the upper directory of the store; Root is the state directory above it (see upperstore.Options).
	Dir, Root string
	// Boot names this daemon process; it is the first half of the change token.
	Boot     string
	Clock    clock.Clock
	UID, GID uint32

	SegmentLimit      int64
	CheckpointBytes   int64
	CheckpointRecords int
	// Hook is called at the Points of a call. A test uses it to interleave another call.
	Hook func(Point)
}

// node is a node object. It is in the lower state (unode zero) while only the base tree shows it, and in the
// upper state after a record gave it a unode. A promotion changes the object in place under FS.mu, so every
// handle sees it. kind, base, hasBase and target never change; unode only goes from zero to a value.
type node struct {
	kind    Kind
	unode   atomic.Uint64
	base    lower.BaseNode
	hasBase bool
	target  atomic.Pointer[string]

	// The fields below belong to FS.mu.
	parent *node
	name   string
	refs   int
	pinned bool
}

// merges reports whether a directory shows the entries of a base directory.
func (n *node) merges() bool { return n.kind == KindDir && n.hasBase }

// FS is the merged view of one workspace.
type FS struct {
	v     *lower.VFS
	st    *upperstore.Store
	uid   uint32
	gid   uint32
	mtime int64
	hook  func(Point)

	// gate is held shared by every call that changes the view, and exclusively by the last pass of Changes.
	gate    sync.RWMutex
	mu      sync.Mutex
	next    Handle
	handles map[Handle]*node
	byUnode map[uint64]*node
	byBase  map[string]*node
	root    *node

	memoMu sync.Mutex
	memo   *scanMemo
}

// Open opens the upper store, replays its journal and makes the root handle.
func Open(ctx context.Context, o Options) (*FS, error) {
	if o.Base == nil {
		return nil, syscall.EINVAL
	}
	st, err := upperstore.Open(upperstore.Options{
		Disk: o.Disk, Dir: o.Dir, Root: o.Root, Base: baseSource{o.Base}, BaseCommit: o.Base.BaseTree(), Boot: o.Boot, Clock: o.Clock,
		SegmentLimit: o.SegmentLimit, CheckpointBytes: o.CheckpointBytes, CheckpointRecords: o.CheckpointRecords,
	})
	if err != nil {
		return nil, err
	}
	f := &FS{v: o.Base, st: st, uid: o.UID, gid: o.GID, mtime: o.Base.Time().UnixNano(), hook: o.Hook, next: RootHandle + 1,
		handles: map[Handle]*node{}, byUnode: map[uint64]*node{}, byBase: map[string]*node{}}
	root := &node{kind: KindDir, base: o.Base.BaseRoot(), hasBase: true, refs: 2}
	root.unode.Store(upperstore.RootUnode)
	f.root, f.handles[RootHandle], f.byUnode[upperstore.RootUnode] = root, root, root
	return f, nil
}

// Detach refuses new operations, flushes, and only when the flush succeeds releases the store. A failed flush
// releases nothing and the store keeps refusing, so the call can repeat and fails the same way. Every handle is gone
// after a successful call.
func (f *FS) Detach(context.Context) error { return f.st.Close() }

// Sync makes every operation that returned before the call durable.
func (f *FS) Sync(ctx context.Context) (err error) {
	_, op := f.v.BeginOp(ctx, lower.OpFsync)
	defer func() { op.End(err, 0) }()
	return errno(f.st.Flush())
}

// Checkpoint compacts the journal of the store.
func (f *FS) Checkpoint() error { return errno(f.st.Checkpoint()) }

func (f *FS) Health() error { return f.st.Health() }

// Forget drops a handle. The node object stays while another handle holds it.
func (f *FS) Forget(h Handle) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := f.handles[h]; n != nil && h != RootHandle {
		delete(f.handles, h)
		f.release(n)
	}
}

// DropHandles forgets every handle but the root, at the end of a connection.
func (f *FS) DropHandles() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for h, n := range f.handles {
		if h != RootHandle {
			delete(f.handles, h)
			f.release(n)
		}
	}
}

func (f *FS) node(h Handle) (*node, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n := f.handles[h]; n != nil {
		return n, nil
	}
	return nil, syscall.ESTALE
}

func (f *FS) dirNode(h Handle) (*node, error) {
	n, err := f.node(h)
	if err == nil && n.kind != KindDir {
		return nil, syscall.ENOTDIR
	}
	return n, err
}

// retain counts a handle or a held child on n. The first count registers the object, so that a second lookup
// finds it, and pins its unode in the store. The caller holds mu.
func (f *FS) retain(n *node) error {
	if n.refs++; n.refs > 1 {
		return nil
	}
	if u := n.unode.Load(); u != 0 {
		if err := f.st.Pin(u); err != nil {
			n.refs--
			return errno(err)
		}
		n.pinned, f.byUnode[u] = true, n
	} else if n.hasBase {
		f.byBase[n.base.Path()] = n
	}
	if n.parent != nil {
		if err := f.retain(n.parent); err != nil {
			f.release(n)
			return err
		}
	}
	return nil
}

// release drops one count. The caller holds mu.
func (f *FS) release(n *node) {
	if n.refs--; n.refs > 0 {
		return
	}
	if u := n.unode.Load(); u != 0 {
		if f.byUnode[u] == n {
			delete(f.byUnode, u)
		}
		if n.pinned {
			_ = f.st.Unpin(u)
			n.pinned = false
		}
	} else if f.byBase[n.base.Path()] == n {
		delete(f.byBase, n.base.Path())
	}
	if n.parent != nil {
		f.release(n.parent)
	}
}

// alloc makes a handle that owns one count of n.
func (f *FS) alloc(n *node) Handle {
	h := f.next
	f.next++
	f.handles[h] = n
	return h
}

// move puts n under another directory or name. A registered object moves its count with it.
func (f *FS) move(n, parent *node, name string) error {
	old := n.parent
	if n.refs > 0 && parent != nil {
		if err := f.retain(parent); err != nil {
			return err
		}
	}
	n.parent, n.name = parent, name
	if n.refs > 0 && old != nil {
		f.release(old)
	}
	return nil
}

// Handles counts the handles in the table, the root included.
func (f *FS) Handles() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.handles)
}

func (f *FS) at(p Point) {
	if f.hook != nil {
		f.hook(p)
	}
}

// mutating takes the gate shared and returns its release.
func (f *FS) mutating() func() {
	f.gate.RLock()
	return f.gate.RUnlock
}
