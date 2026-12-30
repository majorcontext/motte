package store

import (
	"bytes"
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

// Cache is tier 1 (decoded trees in memory) and tier 2 (blobs on node-local disk).
type Cache struct {
	Store      Store
	Dir        string
	afterFetch func()
	beforeMark func()
	blobSlots  *blobSlots
	quiet      *quiet
	// buildFetchMost is the most bytes that one build of chunks asks the service for.
	buildFetchMost int64
	BulkEntries    int
	PrefetchN      int
	PrefetchB      int64
	// WriteWorkers is the number of files that a batch writes at the same time.
	WriteWorkers int
	// Pipeline is the number of batches that a miss reads in the background after its own, in the order of the read-ahead.
	Pipeline int

	dirs     sync.Map
	segs     *segStore
	epoch    atomic.Int64
	closed   atomic.Bool
	noStream atomic.Bool
	bgOnce   sync.Once
	bgWG     sync.WaitGroup
	bg       chan struct{}
	own      chan struct{}
	singles  atomic.Int32
	stop     chan struct{}

	// Trees holds the decoded trees. A cache has its own, and a daemon sets that of the repository (TreesOf).
	Trees *TreeCache

	mu       sync.Mutex
	have     map[gitpack.SHA]struct{}
	inflight map[gitpack.SHA]chan struct{}

	BlobHits, BlobMisses, TreeMisses, TreeHits atomic.Int64
	ReadAheadFills                             atomic.Int64
	OwnSlotUses, LoneReads                     atomic.Int64
	// Tel carries the correlation attributes of the spans of this cache.
	Tel tel.Telemetry
}

func NewCache(st Store, dir string) *Cache {
	return &Cache{
		Store: st, Dir: dir, blobSlots: blobPrefetchSlots, quiet: nodeQuiet, buildFetchMost: chunkFetchMost, BulkEntries: 30000, PrefetchN: 4096, PrefetchB: 8 << 20, WriteWorkers: 8, Pipeline: 5,
		Trees:    NewTreeCache(DefaultTreeEntries),
		have:     map[gitpack.SHA]struct{}{},
		inflight: map[gitpack.SHA]chan struct{}{},
	}
}

// BlobPath is the path of the blob in the node cache, whether or not it exists. A cache that was made to follow keeps
// answering with the private file of the blob while that file exists, until Close, so that a reader opens the file that a
// fetch verified.
func (c *Cache) BlobPath(s gitpack.SHA) string { return c.blobPath(context.Background(), s) }

func (c *Cache) blobPath(ctx context.Context, s gitpack.SHA) string {
	following, scratch := c.mode(ctx)
	shared := c.blobPathIn(c.Dir, s)
	if scratch == "" {
		return shared
	}
	private := c.blobPathIn(scratch, s)
	switch {
	case following, fileExists(private):
		return private
	}
	return shared
}

// mode reports whether the cache follows a node cache that another process owns, and the private directory of a cache
// that was made to follow. A following cache never reads or writes a blob file of the node cache; after the promotion
// it writes there and reads the private files as a fallback until Close.
func (c *Cache) mode(ctx context.Context) (following bool, scratch string) {
	if c.segs == nil {
		return false, ""
	}
	return c.segs.mode(ctx)
}

// FollowScratch is the private directory of a cache that was made to follow a node cache that another process owns,
// or empty for a cache that owns its directory.
func (c *Cache) FollowScratch() string {
	following, scratch := c.mode(context.Background())
	if !following {
		return ""
	}
	return scratch
}

func (c *Cache) blobPathIn(dir string, s gitpack.SHA) string {
	h := s.String()
	return filepath.Join(dir, h[:2], h[2:])
}

// writeRoot is the directory that the cache writes in: the node cache, or the private directory of a following cache.
func (c *Cache) writeRoot(ctx context.Context) string {
	if following, scratch := c.mode(ctx); following {
		return scratch
	}
	return c.Dir
}

func fileExists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// countTier2 adds the bytes that the cache wrote in root to Tier2Bytes, unless root is a private directory. The caller
// takes root before it writes, so a promotion in between does not change what the write counts as.
func (c *Cache) countTier2(root string, n int64) {
	if root == c.Dir {
		tier2Written.Add(n)
	}
}

func (c *Cache) Tree(ctx context.Context, sha gitpack.SHA) (*Tree, error) {
	t, _, err := c.treeBulk(ctx, sha, c.BulkEntries)
	return t, err
}

func (c *Cache) TreeLimit(ctx context.Context, sha gitpack.SHA, bulk int) (*Tree, error) {
	t, _, err := c.treeBulk(ctx, sha, bulk)
	return t, err
}

func (c *Cache) treeBulk(ctx context.Context, sha gitpack.SHA, bulk int) (*Tree, int, error) {
	for {
		t, r, mine := c.Trees.claim(ctx, sha)
		if t != nil {
			c.TreeHits.Add(1)
			return t, 0, nil
		}
		start := time.Now()
		if mine {
			c.TreeMisses.Add(1)
			go func() {
				r.ts, r.err = c.bulkTrees(r.ctx, sha, bulk)
				c.Trees.finish(r.ctx, sha, r.ts, r.err == nil)
			}()
		}
		select {
		case <-r.done:
		case <-ctx.Done():
			c.Trees.leave(ctx, r)
		}
		if !mine {
			tel.OpTraceFrom(ctx).Since(tel.WaitFetch, start)
		}
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		if r.err != nil && !mine {
			continue
		}
		if r.err != nil {
			return nil, 0, r.err
		}
		if !mine {
			c.TreeHits.Add(1)
			return r.ts[0], 0, nil
		}
		n := 0
		for _, t := range r.ts {
			n += len(t.Entries)
		}
		return r.ts[0], n, nil
	}
}

func (c *Cache) bulkTrees(ctx context.Context, root gitpack.SHA, maxEntries int) ([]*Tree, error) {
	ts, err := c.Store.TreeBulk(ctx, root, maxEntries)
	if err != nil {
		return nil, err
	}
	if len(ts) == 0 || ts[0].SHA != root {
		return nil, fmt.Errorf("store: the tree answer for %s does not start with it", root)
	}
	for _, t := range ts {
		if got := gitpack.Hash(gitpack.Tree, EncodeTree(t.Entries)); got == t.SHA {
			continue
		}
		if !c.rawTreeMatches(ctx, t) {
			return nil, fmt.Errorf("store: the tree answered for %s does not match its object", t.SHA)
		}
	}
	return ts, nil
}

// rawTreeMatches checks a tree that does not encode to its name, as a tree with unsorted entries or a padded mode does,
// against the stored bytes of the object, which hash to the name.
func (c *Cache) rawTreeMatches(ctx context.Context, t *Tree) bool {
	typ, data, err := c.Store.Object(ctx, t.SHA)
	if err != nil || typ != gitpack.Tree || gitpack.Hash(gitpack.Tree, data) != t.SHA {
		return false
	}
	type key struct {
		name string
		mode uint32
		sha  gitpack.SHA
	}
	want := map[key]int{}
	for _, e := range t.Entries {
		want[key{e.Name, uint32(e.Mode), e.SHA}]++
	}
	for len(data) > 0 {
		sp := bytes.IndexByte(data, ' ')
		if sp < 0 {
			return false
		}
		nul := bytes.IndexByte(data[sp:], 0)
		if nul < 0 || len(data) < sp+nul+1+len(gitpack.SHA{}) {
			return false
		}
		mode, err := strconv.ParseUint(string(data[:sp]), 8, 32)
		if err != nil {
			return false
		}
		name := string(data[sp+1 : sp+nul])
		sha := gitpack.SHA(data[sp+nul+1 : sp+nul+1+len(gitpack.SHA{})])
		data = data[sp+nul+1+len(gitpack.SHA{}):]
		k := key{name, uint32(mode), sha}
		if want[k] == 0 {
			return false
		}
		want[k]--
	}
	for _, n := range want {
		if n != 0 {
			return false
		}
	}
	return true
}

// AddTree puts a decoded tree in the memory tier.
func (c *Cache) AddTree(t *Tree) { c.Trees.put(t) }

// CachedTree returns a tree only when it is already in memory.
func (c *Cache) CachedTree(ctx context.Context, sha gitpack.SHA) *Tree {
	t, _ := c.Trees.get(ctx, sha)
	return t
}

// HasBlob reports whether the blob is in the node cache.
func (c *Cache) HasBlob(s gitpack.SHA) bool { return c.hasBlob(context.Background(), s) }

func (c *Cache) hasBlob(ctx context.Context, s gitpack.SHA) bool {
	if c.segs != nil && c.segs.hasBlob(ctx, s) {
		return true
	}
	c.lock(ctx)
	_, ok := c.have[s]
	c.mu.Unlock()
	if ok {
		return true
	}
	p := c.blobPath(ctx, s)
	if _, err := os.Stat(p); err == nil {
		if p == c.blobPathIn(c.Dir, s) {
			c.lock(ctx)
			c.have[s] = struct{}{}
			c.mu.Unlock()
		}
		return true
	}
	return false
}

// held reports whether the file of the blob is in the node cache with the size of its tree entry. A file of another
// size is removed: a crash or a full disk left it short, and a read must not serve it.
func (c *Cache) held(ctx context.Context, e Entry) bool {
	p := c.blobPath(ctx, e.SHA)
	fi, err := os.Stat(p)
	if err == nil && fi.Size() == e.Size {
		return true
	}
	c.lock(ctx)
	delete(c.have, e.SHA)
	c.mu.Unlock()
	if err == nil {
		_ = os.Remove(p)
	}
	return false
}

// UseSegments makes the cache keep the blobs of at most SegmentBlobMax bytes in append-only segment files in the
// directory seg of the cache, and not one file each. A caller that wants a file for such a blob gets one that the cache
// makes from the segment.
func (c *Cache) UseSegments() error {
	g, err := acquireSegStore(filepath.Join(c.Dir, "seg"))
	if err != nil {
		return err
	}
	c.segs = g
	return nil
}

// UseSegmentsFollowing is UseSegments for a cache whose node cache directory another process owns. The cache reads the
// segments that the owner sealed and no blob file of the node cache, writes only in scratch, a private directory that
// the last Close of the store removes, and writes nothing in the node cache directory until Promote returns nil. A
// second cache of the process on the directory shares the store and its scratch.
func (c *Cache) UseSegmentsFollowing(scratch string) error {
	if err := os.MkdirAll(scratch, 0o700); err != nil {
		return err
	}
	g, err := acquireFollower(filepath.Join(c.Dir, "seg"), scratch)
	if err != nil {
		return err
	}
	c.segs = g
	return nil
}

// Promote makes a following cache the owner of the node cache directory. It first waits with exited, when it is not
// nil, for the process that owns the directory to end, then it polls for the lock until the owner has
// given the directory up or ctx ends; the error of a wait that ended wraps ErrNodeCacheOwned, and the cache goes on as a
// follower. From the return on the cache writes in the node cache directory, and what it fetched into its private
// directory stays readable there until Close. A private blob stays held until an eviction or Close, so a prefetch does
// not store it again in the node cache.
func (c *Cache) Promote(ctx context.Context, exited func(context.Context) error) error {
	if following, _ := c.mode(ctx); !following {
		return nil
	}
	if err := c.segs.promote(ctx, exited); err != nil {
		return err
	}
	c.Promoted()
	return nil
}

// Promoted resets what the cache knows about the node cache after the process became its owner. Promote does it for the
// cache that flips the shared store; every other cache on the directory keeps its presence set and its epoch, and calls
// Promoted, so that a fetch that spans the promotion does not mark a blob that sits in the private directory as held in
// the node cache. A cache that was not following does not need it, and it does no harm.
func (c *Cache) Promoted() {
	c.mu.Lock()
	c.have = map[gitpack.SHA]struct{}{}
	c.epoch.Add(1)
	c.mu.Unlock()
}

// flight is the batch of blobs that one fetch stores. It marks them as held only when the cache did not change from a
// follower to the owner since the fetch began, because a blob that a follower stored is in the private directory.
type flight struct {
	c   *Cache
	ctx context.Context
	chs map[gitpack.SHA]chan struct{}
	ep  int64
	// private is set when the cache followed at the start: the write root was chosen then, so the blobs went to the private
	// directory even when the store flips before Promoted resets this cache.
	private bool
}

func (c *Cache) newFlight(ctx context.Context, chs map[gitpack.SHA]chan struct{}) *flight {
	following, _ := c.mode(ctx)
	return &flight{c: c, ctx: ctx, chs: chs, ep: c.epoch.Load(), private: following}
}

func (f *flight) marks() bool {
	following, _ := f.c.mode(f.ctx)
	return !f.private && !following && f.c.epoch.Load() == f.ep
}

// Close gives up the segments of the cache. The last cache of the process on a directory seals its segment and closes
// the files when their last open blob is closed.
func (c *Cache) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	c.initBackground()
	close(c.stop)
	c.mu.Lock()
	c.mu.Unlock()
	c.bgWG.Wait()
	if c.segs == nil {
		return nil
	}
	return releaseSegStore(c.segs)
}

// OpenHeld opens the blob that the cache holds, and reports false for a blob that it lacks. It fetches nothing.
func (c *Cache) OpenHeld(s gitpack.SHA) (BlobFile, bool) {
	if c.segs != nil {
		if h, ok := c.segs.openBlob(context.Background(), s); ok {
			return BlobFile{h.F, h.Off, h.N, h.Close}, true
		}
	}
	f, err := os.Open(c.BlobPath(s))
	if err != nil {
		return BlobFile{}, false
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return BlobFile{}, false
	}
	return BlobFile{f, 0, fi.Size(), func() { _ = f.Close() }}, true
}

// maxServerBlobBatch is the bound of the blobs that the server returns for one buffered batch read. A batch over it
// fails whole, and a batch planned for the blob stream falls back to the buffered read when the server has no stream, so
// every batch stays under it and the read-ahead takes only what the wanted blob leaves.
const maxServerBlobBatch = 16 << 20

// streams reports whether a batch read goes by the blob stream.
func (c *Cache) streams() bool {
	_, ok := c.Store.(BlobStreamBatcher)
	return ok && c.segs != nil && !c.noStream.Load()
}

// Blob returns the path of the blob of e in the node cache, fetching it (plus read-ahead) if absent or if its file
// does not have the size of its tree entry. next yields read-ahead candidates after e; it may be nil.
func (c *Cache) Blob(ctx context.Context, e Entry, next func(yield func(Entry) bool)) (string, error) {
	if err := c.fetch(ctx, e, next); err != nil {
		return "", err
	}
	if !c.held(ctx, e) {
		if err := c.materialize(ctx, e); err != nil {
			return "", err
		}
	}
	return c.blobPath(ctx, e.SHA), nil
}

// BlobFile is an open blob of the node cache: N bytes at Off of F. The caller reads F and calls Close when it is done,
// and never closes F itself.
type BlobFile struct {
	F      *os.File
	Off, N int64
	closer func()
}

func (b BlobFile) Close() { b.closer() }

// Open is Blob that returns the open blob. A blob that a segment holds is served from the segment file, and every
// other blob from its own file.
func (c *Cache) Open(ctx context.Context, e Entry, next func(yield func(Entry) bool)) (BlobFile, error) {
	for range 2 {
		if err := c.fetch(ctx, e, next); err != nil {
			return BlobFile{}, err
		}
		if c.afterFetch != nil {
			c.afterFetch()
		}
		if h, ok := c.inSegment(ctx, e); ok {
			return BlobFile{h.F, h.Off, h.N, h.Close}, nil
		}
		if f, err := os.Open(c.blobPath(ctx, e.SHA)); err == nil {
			if fi, err := f.Stat(); err == nil && fi.Size() == e.Size {
				return BlobFile{f, 0, e.Size, func() { _ = f.Close() }}, nil
			}
			_ = f.Close()
		}
	}
	return BlobFile{}, fmt.Errorf("store: the blob %s is not in the cache after a fetch", e.SHA)
}

func (c *Cache) candidateHeld(ctx context.Context, e Entry) bool {
	if c.segs != nil && e.Size <= SegmentBlobMax {
		return c.segs.hasBlob(ctx, e.SHA)
	}
	return c.hasBlob(ctx, e.SHA)
}

func (c *Cache) inSegment(ctx context.Context, e Entry) (SegHandle, bool) {
	if c.segs == nil {
		return SegHandle{}, false
	}
	h, ok := c.segs.openBlob(ctx, e.SHA)
	if ok && h.N != e.Size {
		h.close(ctx)
		return SegHandle{}, false
	}
	return h, ok
}

func (c *Cache) materialize(ctx context.Context, e Entry) error {
	h, ok := c.inSegment(ctx, e)
	if !ok {
		return fmt.Errorf("store: the blob %s is not in the cache after a fetch", e.SHA)
	}
	return c.publishSegment(ctx, e.SHA, h)
}

func (c *Cache) publishSegment(ctx context.Context, s gitpack.SHA, h SegHandle) error {
	defer h.close(ctx)
	return c.publish(ctx, s, h.N, func(w io.Writer) error {
		_, err := io.Copy(w, io.NewSectionReader(h.F, h.Off, h.N))
		return err
	})
}

func (c *Cache) fetch(ctx context.Context, e Entry, next func(yield func(Entry) bool)) error {
	s := e.SHA
	fetched := false
	var ownErr error
	for {
		if h, ok := c.inSegment(ctx, e); ok {
			h.close(ctx)
			c.BlobHits.Add(1)
			return nil
		}
		if c.held(ctx, e) {
			c.BlobHits.Add(1)
			return nil
		}
		if ownErr != nil {
			return ownErr
		}
		if fetched {
			return fmt.Errorf("store: the blob %s has %d bytes in the cache, and its tree entry says %d", s, c.size(ctx, s), e.Size)
		}
		var cands []Entry
		if next != nil {
			next(func(e Entry) bool {
				if e.Size > 1<<20 || e.IsSymlink() {
					return true
				}
				cands = append(cands, e)
				return len(cands) < (1+c.Pipeline)*c.PrefetchN
			})
		}
		for i := 0; i < len(cands); {
			if c.candidateHeld(ctx, cands[i]) {
				cands[i] = cands[len(cands)-1]
				cands = cands[:len(cands)-1]
				continue
			}
			i++
		}
		c.lock(ctx)
		if ch, ok := c.inflight[s]; ok {
			wantSingle := e.Size <= gitpack.MaxObjectBytes && !c.closed.Load()
			single := wantSingle && c.acquireSingle()
			c.mu.Unlock()
			wait := tel.WaitFetch
			if wantSingle && !single {
				wait = tel.WaitSlot
			}
			start := time.Now()
			answered, err := c.awaitBlob(ctx, ch, s, single)
			tel.OpTraceFrom(ctx).Since(wait, start)
			if err != nil {
				return err
			}
			fetched = fetched || answered
			continue
		}
		batch := []gitpack.SHA{s}
		chs := map[gitpack.SHA]chan struct{}{s: make(chan struct{})}
		c.inflight[s] = chs[s]
		var bytes int64
		perBatch := min(c.PrefetchB, maxServerBlobBatch)
		wantedBatch := max(min(perBatch, maxServerBlobBatch-e.Size), 0)
		ci := 0
		take := func(batch *[]gitpack.SHA, chs map[gitpack.SHA]chan struct{}, bytes *int64, readAhead int64) {
			for ; ci < len(cands) && len(*batch) < c.PrefetchN; ci++ {
				e := cands[ci]
				if *bytes+e.Size > readAhead {
					return
				}
				_, have := c.have[e.SHA]
				_, flying := c.inflight[e.SHA]
				if have || flying {
					continue
				}
				ch := make(chan struct{})
				chs[e.SHA] = ch
				c.inflight[e.SHA] = ch
				*batch = append(*batch, e.SHA)
				*bytes += e.Size
			}
		}
		detach := e.Size <= gitpack.MaxObjectBytes && !c.closed.Load()
		var slot chan struct{}
		if detach {
			slot = c.acquireOwner()
		}
		if slot != nil || !detach {
			take(&batch, chs, &bytes, wantedBatch)
		} else if len(cands) > 0 {
			c.LoneReads.Add(1)
		}
		var res chan error
		if slot != nil {
			if len(batch) > 1 {
				res = make(chan error, 1)
				if slot == c.own {
					c.OwnSlotUses.Add(1)
				}
			} else {
				<-slot
			}
		}
		if e.Size <= gitpack.MaxObjectBytes && !c.closed.Load() {
			for range c.Pipeline {
				if ci >= len(cands) || !c.acquireBackground() {
					break
				}
				more, mchs, mbytes := []gitpack.SHA(nil), map[gitpack.SHA]chan struct{}{}, int64(0)
				take(&more, mchs, &mbytes, perBatch)
				if len(more) == 0 {
					<-c.bg
					break
				}
				c.bgWG.Add(1)
				go c.fetchBackground(tel.WithoutOpTrace(ctx), more, mchs, mbytes, c.bg, nil)
			}
		}
		own := chs[s]
		if res != nil {
			c.bgWG.Add(1)
			go c.fetchBackground(ctx, batch, chs, bytes, slot, res)
		}
		c.mu.Unlock()

		if res != nil {
			select {
			case <-own:
			case <-ctx.Done():
				return ctx.Err()
			}
			select {
			case ownErr = <-res:
			default:
			}
			fetched = true
			continue
		}
		c.BlobMisses.Add(int64(len(batch)))
		var n int
		var err error
		fl := c.newFlight(ctx, chs)
		if e.Size > gitpack.MaxObjectBytes {
			n, err = c.fetchLarge(ctx, s, e.Size)
		} else {
			n, err = c.fetchTraced(ctx, batch, bytes, fl.release)
		}
		fl.finish(batch, n)
		if err != nil {
			return err
		}
		fetched = true
	}
}

// timedLock takes a lock of the node cache and reports the wait for one that is not free to the operation of ctx. A free
// lock costs no clock read.
func timedLock(ctx context.Context, try func() bool, lock func()) {
	if try() {
		return
	}
	start := time.Now()
	ot := tel.OpTraceFrom(ctx)
	lock()
	ot.Since(tel.WaitLock, start)
}

func (c *Cache) lock(ctx context.Context) {
	timedLock(ctx, c.mu.TryLock, c.mu.Lock)
}

const maxSingles = 8

func (c *Cache) acquireSingle() bool {
	if c.singles.Add(1) > maxSingles {
		c.singles.Add(-1)
		return false
	}
	c.bgWG.Add(1)
	return true
}

// errRaceLost is the cause of the cancel of a single read that the batch in flight outlasted: the batch ended, with the blob or with an error. The read stopped
// by design, so the store logs it below error level.
var errRaceLost = errors.New("store: the batch ended before the single read")

// awaitBlob waits for a batch that has the blob s in flight. A foreground reader with a single token also reads the blob
// alone and takes the first answer, because a batch may be a long way from its blob. It reports whether the single read stored the
// blob, so that a blob of the wrong size fails the reader and does not start another single read.
func (c *Cache) awaitBlob(ctx context.Context, ch <-chan struct{}, s gitpack.SHA, single bool) (bool, error) {
	var res chan error
	var cancel context.CancelCauseFunc
	if single {
		c.initBackground()
		var sctx context.Context
		sctx, cancel = context.WithCancelCause(ctx)
		defer func() {
			if ctx.Err() == nil {
				cancel(nil)
			}
		}()
		res = make(chan error, 1)
		go func() {
			select {
			case <-c.stop:
				cancel(nil)
			case <-sctx.Done():
			}
		}()
		go func() {
			defer c.bgWG.Done()
			defer c.singles.Add(-1)
			_, err := c.fetchBlobs(sctx, []gitpack.SHA{s}, nil)
			res <- err
		}()
	}
	for {
		select {
		case <-ch:
			if cancel != nil && ctx.Err() == nil && !c.stopped() {
				cancel(errRaceLost)
			}
			return false, nil
		case err := <-res:
			if err == nil {
				return true, nil
			}
			res = nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
}

// release wakes the readers of one blob of the batch as soon as the blob is stored, and takes the blob out of chs, so
// that finish wakes only the blobs that are left.
func (f *flight) release(sha gitpack.SHA) {
	c := f.c
	if c.beforeMark != nil {
		c.beforeMark()
	}
	c.lock(f.ctx)
	defer c.mu.Unlock()
	if ch, ok := f.chs[sha]; ok {
		if f.marks() {
			c.have[sha] = struct{}{}
		}
		delete(c.inflight, sha)
		delete(f.chs, sha)
		close(ch)
	}
}

func (f *flight) finish(batch []gitpack.SHA, n int) {
	c := f.c
	if c.beforeMark != nil {
		c.beforeMark()
	}
	got := map[gitpack.SHA]bool{}
	for _, h := range batch[:n] {
		got[h] = true
	}
	c.lock(f.ctx)
	for k, ch := range f.chs {
		if got[k] && f.marks() {
			c.have[k] = struct{}{}
		}
		delete(c.inflight, k)
		close(ch)
	}
	c.mu.Unlock()
}

func (c *Cache) stopped() bool {
	select {
	case <-c.stop:
		return true
	default:
		return false
	}
}

func (c *Cache) initBackground() {
	c.bgOnce.Do(func() {
		c.bg = make(chan struct{}, max(c.Pipeline, 0)+1)
		c.own = make(chan struct{}, 1)
		c.stop = make(chan struct{})
	})
}

// acquireOwner returns the slot for the batch of a miss: the slot that only misses use, else a background slot, else nil.
func (c *Cache) acquireOwner() chan struct{} {
	c.initBackground()
	select {
	case c.own <- struct{}{}:
		return c.own
	default:
	}
	if c.acquireBackground() {
		return c.bg
	}
	return nil
}

func (c *Cache) acquireBackground() bool {
	c.initBackground()
	select {
	case c.bg <- struct{}{}:
		return true
	default:
		return false
	}
}

// fetchBackground outlives the request of the miss, so only Close ends it.
func (c *Cache) fetchBackground(req context.Context, batch []gitpack.SHA, chs map[gitpack.SHA]chan struct{}, bytes int64, slot chan struct{}, own chan<- error) {
	defer c.bgWG.Done()
	defer func() { <-slot }()
	ctx, cancel := context.WithCancel(context.WithoutCancel(req))
	defer cancel()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-c.stop:
			cancel()
		case <-done:
		}
	}()
	c.BlobMisses.Add(int64(len(batch)))
	fl := c.newFlight(ctx, chs)
	n, err := c.fetchTraced(ctx, batch, bytes, fl.release)
	if own != nil {
		own <- err
	}
	fl.finish(batch, n)
}

func (c *Cache) size(ctx context.Context, s gitpack.SHA) int64 {
	fi, err := os.Stat(c.blobPath(ctx, s))
	if err != nil {
		return -1
	}
	return fi.Size()
}

const streamGroupBytes = 256 << 10

const tmpPrefix = ".tmp-"

// tier2Written is the number of blob bytes that this process wrote to the node cache.
var tier2Written atomic.Int64

// Tier2Bytes is the number of blob bytes that this process wrote to the node cache, plus the size of the cache
// that SeedTier2Bytes found at startup.
func Tier2Bytes() int64 { return tier2Written.Load() }

// SeedTier2Bytes adds the size of the cache directory at startup to Tier2Bytes.
func SeedTier2Bytes(n int64) { tier2Written.Add(n) }

// fetchTraced is fetchBlobs under the span of a read-ahead when the batch holds more than the wanted blob.
func (c *Cache) fetchTraced(ctx context.Context, batch []gitpack.SHA, extraBytes int64, stored func(gitpack.SHA)) (int, error) {
	if len(batch) < 2 {
		return c.fetchBlobs(ctx, batch, stored)
	}
	ctx, sp := c.Tel.Start(ctx, "vfs.readahead", attribute.Int("files", len(batch)), attribute.Int64("bytes", extraBytes))
	n, err := c.fetchBlobs(ctx, batch, stored)
	sp.SetAttributes(attribute.Int("fetched", n), attribute.Bool("fell_back", err == nil && n < len(batch)))
	tel.Finish(sp, err)
	return n, err
}

// fetchBlobs reads batch and stores it in the node cache. When the store refuses the whole batch, it
// retries the first blob alone; the read-ahead blobs are not worth failing the one that is wanted.
func (c *Cache) fetchBlobs(ctx context.Context, batch []gitpack.SHA, stored func(gitpack.SHA)) (int, error) {
	return c.fetchAsking(ctx, batch, stored, func(int) error { return nil })
}

func (c *Cache) fetchAsking(ctx context.Context, batch []gitpack.SHA, stored func(gitpack.SHA), before func(int) error) (int, error) {
	if err := before(len(batch)); err != nil {
		return 0, err
	}
	if bs, ok := c.Store.(BlobStreamBatcher); ok && c.streams() {
		n, err := c.streamBlobs(ctx, bs, batch, stored)
		if err != nil && n == 0 && len(batch) > 1 && !errors.Is(err, ErrNoBlobStream) {
			if err := before(1); err != nil {
				return 0, err
			}
			n, err = c.streamBlobs(ctx, bs, batch[:1], stored)
		}
		switch {
		case errors.Is(err, ErrNoBlobStream):
			c.noStream.Store(true)
			if err := before(len(batch)); err != nil {
				return 0, err
			}
		case err != nil && n > 0:
			return n, nil
		default:
			return n, err
		}
	}
	n := len(batch)
	first := ctx
	if n > 1 {
		first = WithSizeRefusal(ctx)
	}
	data, err := c.Store.Blobs(first, batch)
	if err != nil && n > 1 {
		if err := before(1); err != nil {
			return 0, err
		}
		n = 1
		data, err = c.Store.Blobs(ctx, batch[:1])
	}
	if err != nil {
		return 0, err
	}
	var g errgroup.Group
	g.SetLimit(max(c.WriteWorkers, 1))
	var small []segBlob
	for i, b := range data[:n] {
		if c.segs != nil && len(b) <= SegmentBlobMax {
			if got := gitpack.Hash(gitpack.Blob, b); got != batch[i] {
				_ = g.Wait()
				return 0, fmt.Errorf("store: the blob answered for %s hashes to %s", batch[i], got)
			}
			small = append(small, segBlob{batch[i], b})
			continue
		}
		g.Go(func() error { return c.writeBlob(ctx, batch[i], b) })
	}
	if len(small) > 0 {
		wrote, err := c.segs.putBlobs(ctx, small)
		tier2Written.Add(wrote)
		if err != nil {
			_ = g.Wait()
			return 0, err
		}
	}
	if err := g.Wait(); err != nil {
		return 0, err
	}
	return n, nil
}

// streamBlobs returns the number of blobs of the batch, from the first, that it stored.
func (c *Cache) streamBlobs(ctx context.Context, bs BlobStreamBatcher, batch []gitpack.SHA, stored func(gitpack.SHA)) (int, error) {
	var pending []segBlob
	size, n := 0, 0
	done := func(sha gitpack.SHA) {
		n++
		if stored != nil {
			stored(sha)
		}
	}
	flush := func() error {
		wrote, err := c.segs.putBlobs(ctx, pending)
		tier2Written.Add(wrote)
		if err != nil {
			return err
		}
		for _, b := range pending {
			done(b.sha)
		}
		pending, size = nil, 0
		return nil
	}
	last := time.Now()
	err := bs.StreamBlobs(ctx, batch, func(sha gitpack.SHA, data []byte) error {
		noteSilence(ctx, time.Since(last))
		defer func() { last = time.Now() }()
		if got := gitpack.Hash(gitpack.Blob, data); got != sha {
			return fmt.Errorf("store: the blob answered for %s hashes to %s", sha, got)
		}
		if len(data) > SegmentBlobMax {
			if err := flush(); err != nil {
				return err
			}
			if err := c.writeBlob(ctx, sha, data); err != nil {
				return err
			}
			done(sha)
			return nil
		}
		pending, size = append(pending, segBlob{sha, data}), size+len(data)
		if n == 0 || size >= streamGroupBytes {
			return flush()
		}
		return nil
	})
	noteSilence(ctx, time.Since(last))
	if ferr := flush(); err == nil {
		err = ferr
	}
	return n, err
}

// CopyBlob streams the blob s of size bytes, or of the size that the store gives when size is negative, from st to w through the buffers of one copy and the hash that checks it,
// and holds nothing of the blob in memory. It fails unless the stream has the size and the hash of the name, and w
// has then received bytes that the caller must discard on an error.
func CopyBlob(ctx context.Context, st Store, s gitpack.SHA, size int64, w io.Writer) error {
	bs, ok := st.(BlobStreamer)
	if !ok {
		return fmt.Errorf("store: the blob %s has %d bytes, and the store cannot stream it", s, size)
	}
	got, rc, err := bs.OpenBlob(ctx, s)
	if err != nil {
		return err
	}
	defer rc.Close()
	defer tel.OpTraceFrom(ctx).Since(tel.LargeCopy, time.Now())
	if size < 0 {
		size = got
	}
	name := sha1.New()
	_, _ = fmt.Fprintf(name, "blob %d\x00", size)
	n, err := io.Copy(io.MultiWriter(w, name), io.LimitReader(rc, size+1))
	if err == nil && (n != size || got != size || !bytes.Equal(name.Sum(nil), s[:])) {
		err = fmt.Errorf("store: the blob answered for %s has %d bytes of %d and does not hash to its name", s, n, size)
	}
	return err
}

// File returns the file of the blob s in the node cache, fetching it first when the cache lacks it, by a stream when
// the store has one. A caller that needs the bytes of a blob by name, and has no tree entry, uses it.
func (c *Cache) File(ctx context.Context, s gitpack.SHA) (*os.File, error) {
	for range 4 {
		if f, err := os.Open(c.blobPath(ctx, s)); err == nil {
			return f, nil
		}
		if c.segs != nil {
			if h, ok := c.segs.openBlob(ctx, s); ok {
				if err := c.publishSegment(ctx, s, h); err != nil {
					return nil, err
				}
				if f, err := os.Open(c.blobPath(ctx, s)); err == nil {
					return f, nil
				}
				continue
			}
		}
		var err error
		if _, ok := c.Store.(BlobStreamer); ok {
			_, err = c.fetchLarge(ctx, s, -1)
		} else {
			_, err = c.fetchBlobs(ctx, []gitpack.SHA{s}, nil)
		}
		if err != nil {
			return nil, err
		}
	}
	return nil, fmt.Errorf("store: the blob %s is not in the cache after a fetch", s)
}

// Spool creates the locked temporary file of an upload that the caller then streams into and hands to Adopt.
func (c *Cache) Spool() (*os.File, error) {
	dir := filepath.Join(c.writeRoot(context.Background()), "spool")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return createTemp(dir)
}

// Adopt moves the spool file tmp, which holds the blob s, to its place in the directory where Spool made it, so a
// promotion between the two calls never makes a rename across directories.
func (c *Cache) Adopt(tmp *os.File, s gitpack.SHA, size int64) error {
	if c.closed.Load() {
		return errCacheClosed
	}
	root := filepath.Dir(filepath.Dir(tmp.Name()))
	p := c.blobPathIn(root, s)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), p); err != nil {
		return err
	}
	c.countTier2(root, size)
	return nil
}

// fetchLarge streams a blob over gitpack.MaxObjectBytes into the node cache. The cache file is the blob only after
// the whole stream has the size of its tree entry, or the size that the store gives when size is negative, and the
// hash of its name.
func (c *Cache) fetchLarge(ctx context.Context, s gitpack.SHA, size int64) (int, error) {
	if c.closed.Load() {
		return 0, errCacheClosed
	}
	root := c.writeRoot(ctx)
	p := c.blobPathIn(root, s)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return 0, err
	}
	tmp, err := createTemp(filepath.Dir(p))
	if err != nil {
		return 0, err
	}
	defer tmp.Close()
	if err = CopyBlob(ctx, c.Store, s, size, tmp); err == nil {
		if size, err = tmp.Seek(0, io.SeekCurrent); err == nil {
			err = os.Rename(tmp.Name(), p)
		}
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
		return 0, err
	}
	c.countTier2(root, size)
	return 1, nil
}

func (c *Cache) Keep(names []gitpack.SHA, blobs [][]byte) error { return c.keep(names, blobs, false) }

func (c *Cache) KeepVerified(names []gitpack.SHA, blobs [][]byte) error {
	return c.keep(names, blobs, true)
}

func (c *Cache) keep(names []gitpack.SHA, blobs [][]byte, verified bool) error {
	var small []segBlob
	var errs []error
	for i, b := range blobs {
		if c.HasBlob(names[i]) {
			continue
		}
		if !verified {
			if got := gitpack.Hash(gitpack.Blob, b); got != names[i] {
				errs = append(errs, fmt.Errorf("store: the blob kept for %s hashes to %s", names[i], got))
				continue
			}
		}
		if c.segs != nil && len(b) <= SegmentBlobMax {
			small = append(small, segBlob{names[i], b})
			continue
		}
		if err := c.publish(context.Background(), names[i], int64(len(b)), func(w io.Writer) error { _, err := w.Write(b); return err }); err != nil {
			tier2WriteFailures.Add(1)
			errs = append(errs, err)
		}
	}
	if len(small) > 0 {
		wrote, err := c.segs.putBlobs(context.Background(), small)
		tier2Written.Add(wrote)
		if err != nil {
			tier2WriteFailures.Add(1)
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

var errCacheClosed = errors.New("store: the cache is closed")

var tier2WriteFailures atomic.Int64

func Tier2WriteFailures() int64 { return tier2WriteFailures.Load() }

func (c *Cache) writeBlob(ctx context.Context, s gitpack.SHA, b []byte) error {
	if got := gitpack.Hash(gitpack.Blob, b); got != s {
		return fmt.Errorf("store: the blob answered for %s hashes to %s", s, got)
	}
	return c.publish(ctx, s, int64(len(b)), func(w io.Writer) error {
		_, err := w.Write(b)
		return err
	})
}

func (c *Cache) ensureDir(dir string) error {
	if _, ok := c.dirs.Load(dir); ok {
		return nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	c.dirs.Store(dir, struct{}{})
	return nil
}

// publish writes the size bytes that fill produces to the file of the blob s and renames the file to its name when the
// fill ends. The rename is not synced, so a power loss can leave a short or wrong file under the name, and a reader that
// needs the bytes checks them.
func (c *Cache) publish(ctx context.Context, s gitpack.SHA, size int64, fill func(io.Writer) error) error {
	if c.closed.Load() {
		return errCacheClosed
	}
	root := c.writeRoot(ctx)
	defer tel.OpTraceFrom(ctx).Since(tel.LocalWrite, time.Now())
	p := c.blobPathIn(root, s)
	dir := filepath.Dir(p)
	for try := 0; ; try++ {
		if err := c.ensureDir(dir); err != nil {
			return err
		}
		err := publishTemp(dir, p, fill)
		if errors.Is(err, fs.ErrNotExist) && try == 0 {
			c.dirs.Delete(dir)
			continue
		}
		if err == nil {
			c.countTier2(root, size)
		}
		return err
	}
}

func publishTemp(dir, p string, fill func(io.Writer) error) error {
	tmp, err := createTemp(dir)
	if err != nil {
		return err
	}
	defer tmp.Close()
	if err := fill(tmp); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := os.Rename(tmp.Name(), p); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	return nil
}

// createTemp creates a temporary file in dir. The node cache has one owner, so a temporary file older than the process is
// the leftover of a dead writer, and the sweep of the start removes it.
func createTemp(dir string) (*os.File, error) { return os.CreateTemp(dir, tmpPrefix) }

// ReadBlob returns blob bytes from the node cache. It is the one reader that holds a blob in memory whole, so it refuses
// an entry over gitpack.MaxObjectBytes before it asks the cache, which another workspace may have filled with such a
// blob by its name.
func (c *Cache) ReadBlob(ctx context.Context, e Entry) ([]byte, error) {
	if e.Size > gitpack.MaxObjectBytes {
		return nil, fmt.Errorf("store: the blob %s has %d bytes, over the %d that a read holds in memory", e.SHA, e.Size, gitpack.MaxObjectBytes)
	}
	f, err := c.Open(ctx, e, nil)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, f.N)
	_, err = io.ReadFull(io.NewSectionReader(f.F, f.Off, f.N), buf)
	return buf, err
}

// RemoveStrayTemps removes the temporary files in dir that are older than this process: a dead writer left them.
func RemoveStrayTemps(dir string) {
	if followingDir(dir) {
		return
	}
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasPrefix(d.Name(), tmpPrefix) {
			return nil
		}
		if fi, err := d.Info(); err == nil && fi.ModTime().Before(processStart) {
			_ = os.Remove(p)
		}
		return nil
	})
}

var processStart = time.Now()

// SeedCacheSize adds the size of the files that an earlier process left in dir to Tier2Bytes. A file that this process
// wrote is already in the figure.
func SeedCacheSize(dir string) {
	if followingDir(dir) {
		return
	}
	var n int64
	_ = filepath.WalkDir(dir, func(_ string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && !strings.HasPrefix(d.Name(), tmpPrefix) {
			if fi, err := d.Info(); err == nil && fi.ModTime().Before(processStart) {
				n += fi.Size()
			}
		}
		return nil
	})
	SeedTier2Bytes(n)
}
