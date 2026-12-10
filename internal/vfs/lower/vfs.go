// Package vfs is the node-local lazy workspace: a git tree served over FUSE as the read-only lower layer of a
// kernel overlay.
package lower

import (
	"context"
	"errors"
	"hash/fnv"
	"io"
	"strings"
	"sync"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/gitpack"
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
	// nodeLog is the file log of the raw bridge, closed with v. logState says what the mount of v does with it; Close
	// waits for a mount in progress and ends the state for good. A leaked log stays open, because its server may run.
	logMu     sync.Mutex
	logCond   *sync.Cond
	logState  logState
	nodeLog   io.Closer
	logKey    string
	logLeaked bool

	// upperFS reads the upper directory of the kernel overlay that mounts over this lower layer.
	upperFS upperdir.FS
	upper   string

	tel tel.Telemetry
	clk clock.Clock
	statsState
	cancelStats context.CancelFunc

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
		if cfg.CacheDir != "" {
			v.c.Trees = store.SharedTrees
			if err := v.c.UseSegments(); err != nil {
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

// Close writes the last vfs.stats record. The upper directory stays on disk.
func (v *VFS) Close() {
	v.cancelStats()
	if v.cancelPrefetch != nil {
		v.stopCap()
		v.cancelPrefetch()
		v.prefetchWG.Wait()
	}
	v.emitStats(true)
	v.logMu.Lock()
	for v.logState == logMounting {
		v.logCondLocked().Wait()
	}
	l, leaked := v.nodeLog, v.logLeaked
	v.nodeLog, v.logState = nil, logClosed
	v.logMu.Unlock()
	if l != nil && !leaked {
		_ = l.Close()
		nodeLogOwners.Lock()
		for k, o := range nodeLogOwners.paths {
			if o == v {
				delete(nodeLogOwners.paths, k)
			}
		}
		nodeLogOwners.Unlock()
	}
	if v.ownCache {
		_ = v.c.Close()
	}
}

// nodeLogOwners holds the node log paths that a VFS of this process owns, from the mount attempt to Close.
var nodeLogOwners = struct {
	sync.Mutex
	paths map[string]*VFS
}{paths: map[string]*VFS{}}

type logState int

const (
	logIdle logState = iota
	logMounting
	logServing
	logClosed
)

func (v *VFS) logCondLocked() *sync.Cond {
	if v.logCond == nil {
		v.logCond = sync.NewCond(&v.logMu)
	}
	return v.logCond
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
	return v.resolveTo(ctx, p, true)
}

// resolveTo walks the base path p. It loads the tree of the last directory only when loadLast is set.
func (v *VFS) resolveTo(ctx context.Context, p string, loadLast bool) (view, syscall.Errno) {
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
		e, ok := cur.baseTree.Lookup(name)
		if !ok {
			return view{}, syscall.ENOENT
		}
		nv := view{be: e, isDir: e.IsDir() || e.IsGitlink(), isLink: e.IsSymlink()}
		if e.IsDir() && (loadLast || i < len(names)-1) {
			t, err := v.c.Tree(ctx, e.SHA)
			if err != nil {
				return view{}, ioErrno(err)
			}
			nv.baseTree = t
		}
		cur = nv
	}
	return cur, 0
}

type subStats struct {
	files int
	bytes int64
	ok    bool
}

// stats returns file count and bytes under a tree when every subtree is in memory.
func (v *VFS) stats(t *store.Tree) subStats {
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
			nt := v.c.CachedTree(e.SHA)
			if nt == nil {
				st.ok = false
				continue
			}
			c := v.stats(nt)
			st.files += c.files
			st.bytes += c.bytes
			st.ok = st.ok && c.ok
		case e.IsGitlink():
		default:
			st.files++
			st.bytes += e.Size
		}
	}
	if st.ok {
		v.statMu.Lock()
		v.statMemo[t.SHA] = st
		v.statMu.Unlock()
	}
	return st
}
func (v *VFS) walkFiles(t *store.Tree, yield func(store.Entry) bool) bool {
	for _, e := range t.Entries {
		switch {
		case e.IsDir():
			if nt := v.c.CachedTree(e.SHA); nt != nil {
				if !v.walkFiles(nt, yield) {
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
	return v.c.Open(ctx, e, v.readAhead(p))
}

// readAhead yields blobs worth fetching with the one at p: all files under the highest ancestor
// directory whose subtree fits one batch, then the entries that follow that directory in depth-first order, or, when no
// subtree fits, the entries that follow p in depth-first order. The caller stops it at its own limit.
func (v *VFS) readAhead(p string) func(yield func(store.Entry) bool) {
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
			nt := v.c.CachedTree(t.Entries[idx].SHA)
			if nt == nil {
				return
			}
			t = nt
		}
		// candidate roots: the trees on the path, top-down (stack[0].t is the repository root).
		for k, f := range stack {
			st := v.stats(f.t)
			if st.ok && st.files <= v.c.PrefetchN && st.bytes <= v.c.PrefetchB {
				if !v.walkFiles(f.t, yield) || k == 0 {
					return
				}
				v.c.ReadAheadFills.Add(1)
				stack = stack[:k]
				break
			}
		}
		for len(stack) > 0 {
			f := &stack[len(stack)-1]
			f.idx++
			if f.idx >= len(f.t.Entries) {
				stack = stack[:len(stack)-1]
				continue
			}
			e := f.t.Entries[f.idx]
			if e.IsDir() {
				if nt := v.c.CachedTree(e.SHA); nt != nil {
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

func ioErrno(err error) syscall.Errno {
	if errors.Is(err, store.ErrGrantRefused) {
		return syscall.EACCES
	}
	return syscall.EIO
}
