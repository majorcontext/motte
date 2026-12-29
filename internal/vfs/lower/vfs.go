// Package vfs is the node-local lazy workspace: a git tree served over FUSE as the read-only lower layer of a
// kernel overlay.
package lower

import (
	"context"
	"errors"
	"hash/fnv"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/nodeid"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/upperdir"
)

type VFS struct {
	cfg      Config
	c        *store.Cache
	ownCache bool
	mtime    time.Time

	base     gitpack.SHA
	rootTree *store.Tree
	// inoFn replaces inoOf in tests that force two paths to one inode number.
	inoFn func(string) uint64
	// nodeLog is the file log of the raw bridge, closed with v.
	nodeLog io.Closer
	// logHandedOff says that another process appends to the node log, so Close must not cut it.
	logHandedOff atomic.Bool

	// upperFS reads the upper directory of the kernel overlay that mounts over this lower layer.
	upperFS upperdir.FS
	upper   string

	tel tel.Telemetry
	clk clock.Clock
	statsState
	cancelStats context.CancelFunc
	waitStats   func()

	statMu   sync.Mutex
	statMemo map[gitpack.SHA]subStats

	treesReady     chan struct{}
	waitCap        chan struct{}
	stopCap        func()
	cancelPrefetch context.CancelFunc
	prefetchWG     sync.WaitGroup
}

// New opens the workspace of cfg.Base: it reads the commit and its root tree. It runs under the span vfs.open.
func New(ctx context.Context, cfg Config) (*VFS, error) {
	ctx, span := cfg.Telemetry.Start(ctx, "vfs.open", attribute.String("commit", cfg.Base.String()))
	v, err := open(ctx, cfg)
	if err != nil {
		cfg.Telemetry.LogError(ctx, "vfs.open failed", err)
	}
	tel.Finish(span, err)
	return v, err
}

func open(ctx context.Context, cfg Config) (_ *VFS, rerr error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	v := &VFS{cfg: cfg, c: cfg.Cache, statMemo: map[gitpack.SHA]subStats{}}
	v.tel, v.clk = cfg.Telemetry, clock.Or(cfg.Clock)
	v.calls = tel.NewCallStats(v.clk)
	v.published = v.clk.Now()
	if v.published.IsZero() {
		v.published = time.Now()
	}
	if v.c == nil {
		v.c = store.NewCache(cfg.Store, cfg.CacheDir)
		if cfg.Trees != nil {
			v.c.Trees = cfg.Trees
		}
		if cfg.CacheDir != "" {
			var err error
			if cfg.CacheScratch != "" {
				err = v.c.UseSegmentsFollowing(cfg.CacheScratch)
			} else {
				err = v.c.UseSegments()
			}
			if err != nil {
				return nil, err
			}
			v.ownCache = true
			defer func() {
				if rerr != nil {
					_ = v.c.Close()
				}
			}()
		}
	}
	v.c.Tel = cfg.Telemetry
	tree, when := cfg.Tree, cfg.TreeTime
	if tree == (gitpack.SHA{}) {
		var err error
		if tree, when, err = v.c.Trees.Commit(ctx, cfg.Store, cfg.Base); err != nil {
			return nil, err
		}
	}
	v.mtime = when
	prefetch := cfg.Tree != (gitpack.SHA{}) && cfg.Prefetch
	bulk := v.c.BulkEntries
	if prefetch {
		bulk = 1
	}
	rt, err := v.c.TreeLimit(ctx, tree, bulk)
	if err != nil {
		return nil, err
	}
	v.base, v.rootTree = tree, rt
	v.upper, v.upperFS = cfg.UpperDir, cfg.UpperFS
	if cfg.Tree != (gitpack.SHA{}) {
		v.upper = v.c.Dir
	} else if v.upperFS == nil {
		if v.upperFS = defaultUpperFS(cfg.UpperDir); v.upperFS == nil {
			return nil, errors.New("lower: Config.UpperFS is required on this operating system")
		}
	}
	sctx, cancel := context.WithCancel(context.Background())
	v.cancelStats = cancel
	v.startStats(sctx)
	if prefetch {
		v.startPrefetch(ctx)
	}
	return v, nil
}

// SetNodeLog sets the node log that a raw bridge made by MountIntree creates, before the mount. It is for a process that
// decides after New whether it mounts afresh or takes a mount over.
func (v *VFS) SetNodeLog(path string) { v.cfg.NodeLog = path }

// NodeLogFile is the open, locked file of the node log, or nil when the bridge keeps its ids in memory. A takeover server
// passes it, so the lock moves with the mount. The caller must not close it.
func (v *VFS) NodeLogFile() *os.File {
	if l, ok := v.nodeLog.(*nodeid.FileLog); ok {
		return l.File()
	}
	return nil
}

// Close writes the last vfs.stats record. The upper directory stays on disk.
func (v *VFS) Close() {
	v.cancelStats()
	v.waitStats()
	if v.cancelPrefetch != nil {
		v.stopCap()
		v.cancelPrefetch()
		v.prefetchWG.Wait()
	}
	v.emitStats(true)
	v.emitSketch()
	if r, ok := v.nodeLog.(interface{ Release() error }); ok && v.logHandedOff.Load() {
		_ = r.Release()
	} else if v.nodeLog != nil {
		_ = v.nodeLog.Close()
	}
	if v.ownCache {
		_ = v.c.Close()
	}
}

// view is the state of one path in the base tree.
type view struct {
	be       store.Entry
	baseTree *store.Tree
	isDir    bool
	isLink   bool
}

func (w *view) kindMode() uint32 {
	switch {
	case w.isDir:
		return syscall.S_IFDIR
	case w.isLink:
		return syscall.S_IFLNK
	}
	return syscall.S_IFREG
}

// resolve walks p through the base tree.
func (v *VFS) resolve(ctx context.Context, p string) (view, syscall.Errno) {
	return v.resolveTo(ctx, p, false)
}

// hides reports whether the mount leaves out entry i of t.
func (v *VFS) hides(t *store.Tree, i int) bool { return !v.cfg.Layer && t.Control(i) }

// child finds the entry name of t that the mount shows.
func (v *VFS) child(t *store.Tree, name string) (int, bool) {
	i, ok := t.Index(name)
	return i, ok && !v.hides(t, i)
}

// resolveTo walks the base path p. A recorded path is one that this workspace saw, perhaps before the mount left its name
// out, so it always resolves, and the tree of its last directory is not loaded.
func (v *VFS) resolveTo(ctx context.Context, p string, recorded bool) (view, syscall.Errno) {
	cur := view{isDir: true, baseTree: v.rootTree}
	if p == "" {
		return cur, 0
	}
	if errno := v.awaitTrees(ctx); errno != 0 {
		return view{}, errno
	}
	names := strings.Split(p, "/")
	for i, name := range names {
		if !cur.isDir {
			return view{}, syscall.ENOTDIR
		}
		if cur.baseTree == nil {
			return view{}, syscall.ENOENT
		}
		idx, ok := cur.baseTree.Index(name)
		if !ok || !recorded && v.hides(cur.baseTree, idx) {
			return view{}, syscall.ENOENT
		}
		e := cur.baseTree.Entries[idx]
		nv := view{be: e, isDir: e.IsDir() || e.IsGitlink(), isLink: e.IsSymlink()}
		if e.IsDir() && (!recorded || i < len(names)-1) {
			t, err := v.c.Tree(ctx, e.SHA)
			if err != nil {
				return view{}, ioErrno(ctx, err)
			}
			nv.baseTree = t
		}
		cur = nv
	}
	return cur, 0
}

// The bounds of the read-ahead: a tree can name one subtree more than once.
const (
	maxAheadDepth = 512
	maxAheadSteps = 1 << 16
	maxSubStat    = 1 << 50
)

type subStats struct {
	files, dirs int64
	bytes       int64
	ok          bool
}

func (s *subStats) add(o subStats) {
	s.files, s.dirs, s.bytes = min(s.files+o.files, maxSubStat), min(s.dirs+o.dirs, maxSubStat), min(s.bytes+o.bytes, maxSubStat)
}

// stats counts the files, the directories and the bytes under a tree when every subtree is in memory. It stops at the
// first subtree that is not, because only a whole count is kept.
func (v *VFS) stats(ctx context.Context, t *store.Tree, depth int) subStats {
	if depth > maxAheadDepth {
		return subStats{}
	}
	v.statMu.Lock()
	if st, ok := v.statMemo[t.SHA]; ok {
		v.statMu.Unlock()
		return st
	}
	v.statMu.Unlock()
	st := subStats{ok: true}
	for _, e := range t.Entries {
		switch {
		case e.IsDir():
			nt := v.c.CachedTree(ctx, e.SHA)
			if nt == nil {
				return subStats{}
			}
			c := v.stats(ctx, nt, depth+1)
			if !c.ok {
				return subStats{}
			}
			c.dirs++
			st.add(c)
		case e.IsGitlink():
		default:
			st.add(subStats{files: 1, bytes: max(e.Size, 0)})
		}
	}
	v.statMu.Lock()
	v.statMemo[t.SHA] = st
	v.statMu.Unlock()
	return st
}

func (v *VFS) walkFiles(ctx context.Context, t *store.Tree, yield func(store.Entry) bool) bool {
	for _, e := range t.Entries {
		switch {
		case e.IsDir():
			if nt := v.c.CachedTree(ctx, e.SHA); nt != nil {
				if !v.walkFiles(ctx, nt, yield) {
					return false
				}
			}
		case e.IsGitlink():
		default:
			if !yield(e) {
				return false
			}
		}
	}
	return true
}

// openBlob opens the blob of the entry e at the base path p. The first open of a file fetches the small blobs of its
// neighbours with it, so that a transport that opens the files of a directory pays one round trip, not one for each.
func (v *VFS) openBlob(ctx context.Context, p string, e store.Entry) (store.BlobFile, error) {
	bf, err := v.c.Open(ctx, e, v.readAhead(ctx, p))
	if err == nil {
		v.noteRead(e.SHA)
	}
	return bf, err
}

// readAhead yields blobs worth fetching with the one at p: all files under the highest ancestor
// directory whose subtree fits one batch, then the entries that follow that directory in depth-first order, or, when no
// subtree fits, the entries that follow p in depth-first order. The caller stops it at its own limit.
func (v *VFS) readAhead(ctx context.Context, p string) func(yield func(store.Entry) bool) {
	return func(yield func(store.Entry) bool) {
		comps := strings.Split(p, "/")
		type frame struct {
			t   *store.Tree
			idx int
		}
		var stack []frame
		t := v.rootTree
		for i, c := range comps {
			var idx = -1
			for j := range t.Entries {
				if t.Entries[j].Name == c {
					idx = j
					break
				}
			}
			if idx < 0 {
				return
			}
			stack = append(stack, frame{t, idx})
			if i == len(comps)-1 {
				break
			}
			nt := v.c.CachedTree(ctx, t.Entries[idx].SHA)
			if nt == nil {
				return
			}
			t = nt
		}
		// candidate roots: the trees on the path, top-down (stack[0].t is the repository root).
		for k, f := range stack {
			st := v.stats(ctx, f.t, 0)
			if st.ok && max(st.files, st.dirs) <= int64(v.c.PrefetchN) && st.bytes <= v.c.PrefetchB {
				if !v.walkFiles(ctx, f.t, yield) || k == 0 {
					return
				}
				v.c.ReadAheadFills.Add(1)
				stack = stack[:k]
				break
			}
		}
		for steps := 0; len(stack) > 0 && steps < maxAheadSteps; steps++ {
			f := &stack[len(stack)-1]
			f.idx++
			if f.idx >= len(f.t.Entries) {
				stack = stack[:len(stack)-1]
				continue
			}
			e := f.t.Entries[f.idx]
			if e.IsDir() {
				if nt := v.c.CachedTree(ctx, e.SHA); nt != nil {
					stack = append(stack, frame{nt, -1})
				}
				continue
			}
			if e.IsGitlink() {
				continue
			}
			if !yield(e) {
				return
			}
		}
	}
}

func (v *VFS) ino(p string) uint64 {
	f := inoOf
	if v.inoFn != nil {
		f = v.inoFn
	}
	if v.cfg.InodeSalt == "" {
		return f(p)
	}
	return f(v.cfg.InodeSalt + "\x00" + p)
}

func inoOf(p string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(p))
	n := h.Sum64() &^ (1 << 63)
	if n < 16 {
		n += 16
	}
	return n
}

func ioErrno(ctx context.Context, err error) syscall.Errno {
	switch {
	case errors.Is(err, store.ErrGrantRefused):
		return syscall.EACCES
	case ctx.Err() != nil && errors.Is(err, context.Canceled):
		return syscall.EINTR
	}
	return syscall.EIO
}

// PromoteCache makes a daemon that follows the node cache the owner of it. It waits for the owner to end, for as long as
// ctx allows. A daemon that owns its cache returns nil at once.
func (v *VFS) PromoteCache(ctx context.Context, exited func(context.Context) error) error {
	if !v.ownCache {
		return nil
	}
	return v.c.Promote(ctx, exited)
}
