//go:build linux

package repos

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/attach"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

const (
	ttl           = time.Hour
	retryDefault  = time.Second
	retryMin      = 100 * time.Millisecond
	retryMax      = 30 * time.Second
	defaultBudget = 30 * time.Second
	defaultMax    = 4096
	directoryMode = syscall.S_IFDIR | 0o755
)

// Opener returns the configuration of the read-only tree of the repository that an attach grant names: the store, the
// cache and the tree of its commit. The caller owns the credentials of the store; the file system never sees them. The
// file system sets the inode salt itself.
type Opener func(ctx context.Context, c grant.Claims) (lower.Config, error)

// Config is what New needs.
type Config struct {
	Attacher Attacher
	Open     Opener
	// Budget is the longest time that a lookup waits for an attach. Zero is 30 seconds.
	Budget    time.Duration
	Clock     clock.Clock
	UID, GID  uint32
	Telemetry tel.Telemetry
	// MaxOwners and MaxNames bound what a sandbox can make the file system remember. Zero is 4096 for each.
	MaxOwners, MaxNames int
}

// entry is the attach of one name. done closes when the attach reaches a result; a result that is not final removes
// the entry, so that a later lookup asks again.
type entry struct {
	done  chan struct{}
	errno syscall.Errno
	// status is the final answer of the control plane, or empty.
	status attach.Status
	// waiting is set between two calls, while the control plane answers pending.
	waiting bool
	tree    *tree
	node    *lower.Node
	inode   *fs.Inode
}

// FS shows the repositories that the attacher answers for under /<owner>/<name>.
type FS struct {
	cfg    Config
	clk    clock.Clock
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu     sync.Mutex
	names  map[string]*entry
	owners map[string]*fs.Inode
	// trees holds the attached repositories; the number of a tree is its index plus one.
	trees []*tree
	// calls counts the attaches that ask the control plane or open a tree. moving is set while a takeover holds the file
	// system: an attach that waits then makes no further call. changed is closed and replaced when calls, moving or
	// the waiting field of an entry changes.
	calls   int
	moving  bool
	closed  bool
	changed chan struct{}
}

// New returns a file system with no attached repository.
func New(cfg Config) *FS {
	if cfg.Budget == 0 {
		cfg.Budget = defaultBudget
	}
	if cfg.MaxOwners == 0 {
		cfg.MaxOwners = defaultMax
	}
	if cfg.MaxNames == 0 {
		cfg.MaxNames = defaultMax
	}
	cfg.MaxNames = min(cfg.MaxNames, lower.MaxTrees)
	f := &FS{cfg: cfg, clk: clock.Or(cfg.Clock), names: map[string]*entry{}, owners: map[string]*fs.Inode{}, changed: make(chan struct{})}
	f.ctx, f.cancel = context.WithCancel(context.Background())
	return f
}

// Root is the root node of the file system.
func (f *FS) Root() fs.InodeEmbedder { return &rootNode{f: f} }

// Stop cancels the attaches that run and refuses new ones, so no other tree shows. It does not wait for them. The trees
// that are open serve on until Close; one that Adopt took over and that no request opened yet stays closed.
func (f *FS) Stop() {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	f.cancel()
}

// Close is Stop, and closes the trees that the attaches opened. It returns when the attaches stopped.
func (f *FS) Close() {
	f.Stop()
	f.wg.Wait()
	f.mu.Lock()
	trees := f.trees
	f.trees = nil
	f.mu.Unlock()
	for _, t := range trees {
		t.close()
	}
}

func (f *FS) bumpLocked() {
	close(f.changed)
	f.changed = make(chan struct{})
}

// settle returns when no attach runs a call, or with the cause of ctx.
func (f *FS) settle(ctx context.Context) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	for {
		f.mu.Lock()
		n, changed := f.calls, f.changed
		f.mu.Unlock()
		if n == 0 {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return fmt.Errorf("repos: %d attaches still run: %w", n, context.Cause(ctx))
		}
	}
}

func (f *FS) setMoving(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.moving = on
	f.bumpLocked()
}

func (f *FS) dirAttr(a *fuse.Attr) {
	a.Mode = directoryMode
	a.Nlink = 2
	a.Owner = fuse.Owner{Uid: f.cfg.UID, Gid: f.cfg.GID}
	a.Blksize = 4096
}

func validOwner(owner string) bool { return attach.ValidName(owner + "/a") }

type rootNode struct {
	fs.Inode
	f *FS
}

var (
	_ fs.NodeGetattrer = (*rootNode)(nil)
	_ fs.NodeLookuper  = (*rootNode)(nil)
	_ fs.NodeReaddirer = (*rootNode)(nil)
	_ fs.NodeGetattrer = (*ownerNode)(nil)
	_ fs.NodeLookuper  = (*ownerNode)(nil)
	_ fs.NodeReaddirer = (*ownerNode)(nil)
)

func (n *rootNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	n.f.dirAttr(&out.Attr)
	out.SetTimeout(ttl)
	return 0
}

func (n *rootNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	if !validOwner(name) {
		return nil, syscall.ENOENT
	}
	f := n.f
	f.mu.Lock()
	ino := f.owners[name]
	if ino == nil && len(f.owners) >= f.cfg.MaxOwners {
		f.mu.Unlock()
		return nil, syscall.ENOSPC
	}
	if ino == nil {
		ino = n.NewPersistentInode(ctx, &ownerNode{f: f, owner: name}, fs.StableAttr{Mode: syscall.S_IFDIR})
		n.AddChild(name, ino, true)
		f.owners[name] = ino
	}
	f.mu.Unlock()
	f.dirAttr(&out.Attr)
	out.SetEntryTimeout(ttl)
	out.SetAttrTimeout(ttl)
	return ino, 0
}

// Readdir of the root and of an owner fails, because a sandbox in exclusive caching mode makes a listing authoritative and
// then answers ENOENT for a name that the listing lacks, without asking the daemon.
func (n *rootNode) Readdir(context.Context) (fs.DirStream, syscall.Errno) {
	return nil, syscall.ENOTSUP
}

type ownerNode struct {
	fs.Inode
	f     *FS
	owner string
}

func (n *ownerNode) Getattr(_ context.Context, _ fs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	n.f.dirAttr(&out.Attr)
	out.SetTimeout(ttl)
	return 0
}

func (n *ownerNode) Readdir(context.Context) (fs.DirStream, syscall.Errno) {
	return nil, syscall.ENOTSUP
}

func (n *ownerNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	full := n.owner + "/" + name
	e, errno := n.f.await(ctx, full)
	if errno != 0 {
		return nil, errno
	}
	return n.answer(ctx, full, e, out)
}

// await returns the attached entry of name, or the answer of a lookup that gets none.
func (f *FS) await(ctx context.Context, name string) (*entry, syscall.Errno) {
	if !attach.ValidName(name) {
		return nil, syscall.ENOENT
	}
	e := f.begin(name)
	if e == nil {
		return nil, syscall.ENOSPC
	}
	select {
	case <-e.done:
		return e, e.errno
	default:
	}
	timer := f.clk.NewTimer(f.cfg.Budget)
	defer timer.Stop()
	for {
		f.mu.Lock()
		cut, changed := f.moving && e.waiting, f.changed
		f.mu.Unlock()
		if cut {
			return nil, syscall.EAGAIN
		}
		select {
		case <-e.done:
			return e, e.errno
		case <-changed:
		case <-timer.C:
			return nil, syscall.EAGAIN
		case <-ctx.Done():
			return nil, syscall.EINTR
		}
	}
}

func (n *ownerNode) answer(ctx context.Context, full string, e *entry, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	f := n.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if e.inode == nil {
		e.node = e.tree.vfs.AttachedRoot()
		e.inode = n.NewPersistentInode(ctx, e.node, fs.StableAttr{Mode: syscall.S_IFDIR})
		n.AddChild(full[len(n.owner)+1:], e.inode, true)
	}
	var a fuse.AttrOut
	if errno := e.node.Getattr(ctx, nil, &a); errno != 0 {
		return nil, errno
	}
	out.Attr = a.Attr
	out.SetEntryTimeout(ttl)
	out.SetAttrTimeout(ttl)
	return e.inode, 0
}

// begin returns the entry of name, and starts its attach when there is none. It returns nil when the file system
// already remembers the most names. One attach runs for each name, however
// many lookups wait for it.
func (f *FS) begin(name string) *entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	if e := f.names[name]; e != nil {
		return e
	}
	if f.closed || len(f.names) >= f.cfg.MaxNames {
		return nil
	}
	e := &entry{done: make(chan struct{})}
	f.names[name] = e
	f.wg.Add(1)
	f.calls++
	go f.run(name, e)
	return e
}

// again ends the wait after a pending answer and counts the next call. It reports false when the file system closed.
func (f *FS) again(e *entry, wait time.Duration) bool {
	f.mu.Lock()
	f.calls--
	e.waiting = true
	f.bumpLocked()
	f.mu.Unlock()
	t := f.clk.NewTimer(wait)
	defer t.Stop()
	open := true
	select {
	case <-t.C:
	case <-f.ctx.Done():
		open = false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for open && f.moving {
		changed := f.changed
		f.mu.Unlock()
		select {
		case <-changed:
		case <-f.ctx.Done():
			open = false
		}
		f.mu.Lock()
	}
	f.calls++
	e.waiting = false
	return open
}

func (f *FS) run(name string, e *entry) {
	defer f.wg.Done()
	finish := func(errno syscall.Errno, status attach.Status) {
		f.mu.Lock()
		defer f.mu.Unlock()
		e.errno, e.status = errno, status
		if status == "" {
			delete(f.names, name)
		}
		f.calls--
		f.bumpLocked()
		close(e.done)
	}
	for {
		ans, err := f.cfg.Attacher.Attach(f.ctx, name)
		if err != nil {
			f.cfg.Telemetry.LogError(f.ctx, "attach failed", err)
			finish(syscall.EIO, "")
			return
		}
		switch ans.Status {
		case attach.Denied, attach.NotFound:
			finish(finalErrno[ans.Status], ans.Status)
			return
		case attach.Pending:
			wait := min(max(ans.RetryAfter, retryMin), retryMax)
			if ans.RetryAfter == 0 {
				wait = retryDefault
			}
			if !f.again(e, wait) {
				finish(syscall.EIO, "")
				return
			}
			continue
		case attach.Ready:
			t := &tree{f: f, claims: ans.Claims}
			var errno syscall.Errno
			if t.vfs, errno = f.open(ans.Claims); errno != 0 {
				finish(errno, "")
				return
			}
			f.mu.Lock()
			stopped := f.closed
			if !stopped {
				f.trees = append(f.trees, t)
				t.number, e.tree = uint64(len(f.trees)), t
			}
			f.mu.Unlock()
			if stopped {
				t.close()
				finish(syscall.EIO, "")
				return
			}
			finish(0, attach.Ready)
			return
		}
		finish(syscall.EIO, "")
		return
	}
}

// finalErrno is the answer of a lookup of a name that the control plane settled.
var finalErrno = map[attach.Status]syscall.Errno{attach.Ready: 0, attach.Denied: syscall.EACCES, attach.NotFound: syscall.ENOENT}

func (f *FS) open(c grant.Claims) (*lower.VFS, syscall.Errno) {
	cfg, err := f.cfg.Open(f.ctx, c)
	var v *lower.VFS
	if err == nil {
		cfg.InodeSalt = c.Name
		v, err = lower.New(f.ctx, cfg)
	}
	if err != nil {
		f.cfg.Telemetry.LogError(f.ctx, "open of an attached repository failed", err)
	}
	switch {
	case err == nil:
		return v, 0
	case errors.Is(err, store.ErrGrantRefused):
		return nil, syscall.EACCES
	}
	return nil, syscall.EIO
}
