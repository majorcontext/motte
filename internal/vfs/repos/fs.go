//go:build linux

package repos

import (
	"context"
	"errors"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/majorcontext/motte/attach"
	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/vfs/lower"
	"github.com/majorcontext/motte/internal/vfs/store"
	"github.com/majorcontext/motte/internal/vfs/tel"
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

type state int

const (
	statePending state = iota
	stateReady
	stateFinal
)

// entry is the attach of one name. done closes when the attach reaches a result; a result that is not final removes
// the entry, so that a later lookup asks again.
type entry struct {
	state state
	done  chan struct{}
	errno syscall.Errno
	vfs   *lower.VFS
	node  *lower.Node
	inode *fs.Inode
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
	f := &FS{cfg: cfg, clk: clock.Or(cfg.Clock), names: map[string]*entry{}, owners: map[string]*fs.Inode{}}
	f.ctx, f.cancel = context.WithCancel(context.Background())
	return f
}

// Root is the root node of the file system.
func (f *FS) Root() fs.InodeEmbedder { return &rootNode{f: f} }

// Close ends the attaches that run, and closes the trees that they opened. It returns when they stopped.
func (f *FS) Close() {
	f.cancel()
	f.wg.Wait()
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, e := range f.names {
		if e.vfs != nil {
			e.vfs.Close()
			e.vfs = nil
		}
	}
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

func (n *rootNode) Readdir(context.Context) (fs.DirStream, syscall.Errno) {
	f := n.f
	f.mu.Lock()
	defer f.mu.Unlock()
	seen := map[string]bool{}
	for name, e := range f.names {
		if e.state == stateReady {
			seen[ownerOf(name)] = true
		}
	}
	out := make([]fuse.DirEntry, 0, len(seen))
	for o := range seen {
		out = append(out, fuse.DirEntry{Name: o, Mode: syscall.S_IFDIR})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return fs.NewListDirStream(out), 0
}

func ownerOf(name string) string {
	for i := range name {
		if name[i] == '/' {
			return name[:i]
		}
	}
	return name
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
	f := n.f
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []fuse.DirEntry
	for name, e := range f.names {
		if e.state == stateReady && ownerOf(name) == n.owner {
			out = append(out, fuse.DirEntry{Name: name[len(n.owner)+1:], Mode: syscall.S_IFDIR})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return fs.NewListDirStream(out), 0
}

func (n *ownerNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	full := n.owner + "/" + name
	if !attach.ValidName(full) {
		return nil, syscall.ENOENT
	}
	f := n.f
	e := f.begin(full)
	if e == nil {
		return nil, syscall.ENOSPC
	}
	select {
	case <-e.done:
		return n.answer(ctx, full, e, out)
	default:
	}
	timer := f.clk.NewTimer(f.cfg.Budget)
	defer timer.Stop()
	select {
	case <-e.done:
	case <-timer.C:
		return nil, syscall.EAGAIN
	case <-ctx.Done():
		return nil, syscall.EINTR
	}
	return n.answer(ctx, full, e, out)
}

func (n *ownerNode) answer(ctx context.Context, full string, e *entry, out *fuse.EntryOut) (*fs.Inode, syscall.Errno) {
	f := n.f
	f.mu.Lock()
	defer f.mu.Unlock()
	if e.errno != 0 {
		return nil, e.errno
	}
	if e.inode == nil {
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
	if len(f.names) >= f.cfg.MaxNames {
		return nil
	}
	e := &entry{state: statePending, done: make(chan struct{})}
	f.names[name] = e
	f.wg.Add(1)
	go f.run(name, e)
	return e
}

func (f *FS) run(name string, e *entry) {
	defer f.wg.Done()
	finish := func(errno syscall.Errno, final bool) {
		f.mu.Lock()
		defer f.mu.Unlock()
		e.errno = errno
		switch {
		case errno == 0:
			e.state = stateReady
		case final:
			e.state = stateFinal
		default:
			delete(f.names, name)
		}
		close(e.done)
	}
	for {
		ans, err := f.cfg.Attacher.Attach(f.ctx, name)
		if err != nil {
			f.cfg.Telemetry.LogError(f.ctx, "attach failed", err)
			finish(syscall.EIO, false)
			return
		}
		switch ans.Status {
		case attach.Denied:
			finish(syscall.EACCES, true)
			return
		case attach.NotFound:
			finish(syscall.ENOENT, true)
			return
		case attach.Pending:
			wait := min(max(ans.RetryAfter, retryMin), retryMax)
			if ans.RetryAfter == 0 {
				wait = retryDefault
			}
			t := f.clk.NewTimer(wait)
			select {
			case <-t.C:
			case <-f.ctx.Done():
				t.Stop()
				finish(syscall.EIO, false)
				return
			}
			continue
		case attach.Ready:
			v, err := f.open(ans.Claims)
			if err != nil {
				f.cfg.Telemetry.LogError(f.ctx, "open of an attached repository failed", err)
				errno := syscall.EIO
				if errors.Is(err, store.ErrGrantRefused) {
					errno = syscall.EACCES
				}
				finish(errno, false)
				return
			}
			f.mu.Lock()
			e.vfs, e.node = v, v.AttachedRoot()
			f.mu.Unlock()
			finish(0, true)
			return
		}
		finish(syscall.EIO, false)
		return
	}
}

func (f *FS) open(c grant.Claims) (*lower.VFS, error) {
	cfg, err := f.cfg.Open(f.ctx, c)
	if err != nil {
		return nil, err
	}
	cfg.InodeSalt = c.Name
	return lower.New(f.ctx, cfg)
}
