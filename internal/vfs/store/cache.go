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
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/tel"
)

// Cache is tier 1 (decoded trees in memory) and tier 2 (blobs on node-local disk).
type Cache struct {
	Store       Store
	Dir         string
	BulkEntries int
	PrefetchN   int
	PrefetchB   int64
	// WriteWorkers is the number of files that a batch writes at the same time.
	WriteWorkers int
	// Pipeline is the number of batches that a miss reads in the background after its own, in the order of the read-ahead.
	Pipeline int

	dirs     sync.Map
	segs     *segStore
	closed   atomic.Bool
	noStream atomic.Bool
	bgOnce   sync.Once
	bgWG     sync.WaitGroup
	bg       chan struct{}
	stop     chan struct{}

	mu       sync.Mutex
	trees    map[gitpack.SHA]*Tree
	treeWait map[gitpack.SHA]chan struct{}
	have     map[gitpack.SHA]struct{}
	inflight map[gitpack.SHA]chan struct{}

	BlobHits, BlobMisses, TreeMisses, TreeHits atomic.Int64
	// Tel carries the correlation attributes of the spans of this cache.
	Tel tel.Telemetry
}

func NewCache(st Store, dir string) *Cache {
	return &Cache{
		Store: st, Dir: dir, BulkEntries: 30000, PrefetchN: 4096, PrefetchB: 8 << 20, WriteWorkers: 8, Pipeline: 5,
		trees:    map[gitpack.SHA]*Tree{},
		treeWait: map[gitpack.SHA]chan struct{}{},
		have:     map[gitpack.SHA]struct{}{},
		inflight: map[gitpack.SHA]chan struct{}{},
	}
}

// BlobPath is the path of the blob in the node cache, whether or not it exists.
func (c *Cache) BlobPath(s gitpack.SHA) string {
	h := s.String()
	return filepath.Join(c.Dir, h[:2], h[2:])
}

func (c *Cache) Tree(ctx context.Context, sha gitpack.SHA) (*Tree, error) {
	for {
		c.mu.Lock()
		if t, ok := c.trees[sha]; ok {
			c.mu.Unlock()
			c.TreeHits.Add(1)
			return t, nil
		}
		if ch, ok := c.treeWait[sha]; ok {
			c.mu.Unlock()
			<-ch
			continue
		}
		ch := make(chan struct{})
		c.treeWait[sha] = ch
		c.mu.Unlock()

		c.TreeMisses.Add(1)
		ts, err := c.Store.TreeBulk(ctx, sha, c.BulkEntries)
		c.mu.Lock()
		if err == nil {
			for _, t := range ts {
				c.trees[t.SHA] = t
			}
		}
		delete(c.treeWait, sha)
		close(ch)
		c.mu.Unlock()
		if err != nil {
			return nil, err
		}
	}
}

// AddTree puts a decoded tree in the memory tier.
func (c *Cache) AddTree(t *Tree) {
	c.mu.Lock()
	c.trees[t.SHA] = t
	c.mu.Unlock()
}

// CachedTree returns a tree only when it is already in memory.
func (c *Cache) CachedTree(sha gitpack.SHA) *Tree {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.trees[sha]
}

// HasBlob reports whether the blob is in the node cache.
func (c *Cache) HasBlob(s gitpack.SHA) bool {
	if c.segs != nil && c.segs.Has(s) {
		return true
	}
	c.mu.Lock()
	_, ok := c.have[s]
	c.mu.Unlock()
	if ok {
		return true
	}
	if _, err := os.Stat(c.BlobPath(s)); err == nil {
		c.mu.Lock()
		c.have[s] = struct{}{}
		c.mu.Unlock()
		return true
	}
	return false
}

// held reports whether the file of the blob is in the node cache with the size of its tree entry. A file of another
// size is removed: a crash or a full disk left it short, and a read must not serve it.
func (c *Cache) held(e Entry) bool {
	p := c.BlobPath(e.SHA)
	fi, err := os.Stat(p)
	if err == nil && fi.Size() == e.Size {
		return true
	}
	c.mu.Lock()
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
		if h, ok := c.segs.Open(s); ok {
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

// Blob returns the path of the blob of e in the node cache, fetching it (plus read-ahead) if absent or if its file
// does not have the size of its tree entry. next yields read-ahead candidates after e; it may be nil.
func (c *Cache) Blob(ctx context.Context, e Entry, next func(yield func(Entry) bool)) (string, error) {
	if err := c.fetch(ctx, e, next); err != nil {
		return "", err
	}
	if !c.held(e) {
		if err := c.materialize(e); err != nil {
			return "", err
		}
	}
	return c.BlobPath(e.SHA), nil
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
		if h, ok := c.inSegment(e); ok {
			return BlobFile{h.F, h.Off, h.N, h.Close}, nil
		}
		if f, err := os.Open(c.BlobPath(e.SHA)); err == nil {
			return BlobFile{f, 0, e.Size, func() { _ = f.Close() }}, nil
		}
	}
	return BlobFile{}, fmt.Errorf("store: the blob %s is not in the cache after a fetch", e.SHA)
}

func (c *Cache) candidateHeld(e Entry) bool {
	if c.segs != nil && e.Size <= SegmentBlobMax {
		return c.segs.Has(e.SHA)
	}
	return c.HasBlob(e.SHA)
}

func (c *Cache) inSegment(e Entry) (SegHandle, bool) {
	if c.segs == nil {
		return SegHandle{}, false
	}
	h, ok := c.segs.Open(e.SHA)
	if ok && h.N != e.Size {
		h.Close()
		return SegHandle{}, false
	}
	return h, ok
}

func (c *Cache) materialize(e Entry) error {
	h, ok := c.inSegment(e)
	if !ok {
		return fmt.Errorf("store: the blob %s is not in the cache after a fetch", e.SHA)
	}
	return c.publishSegment(e.SHA, h)
}

func (c *Cache) publishSegment(s gitpack.SHA, h SegHandle) error {
	defer h.Close()
	return c.publish(s, h.N, func(w io.Writer) error {
		_, err := io.Copy(w, io.NewSectionReader(h.F, h.Off, h.N))
		return err
	})
}

func (c *Cache) fetch(ctx context.Context, e Entry, next func(yield func(Entry) bool)) error {
	s := e.SHA
	fetched := false
	for {
		if h, ok := c.inSegment(e); ok {
			h.Close()
			c.BlobHits.Add(1)
			return nil
		}
		if c.held(e) {
			c.BlobHits.Add(1)
			return nil
		}
		if c.segs != nil && !fetched && c.segs.refreshDue() {
			continue
		}
		if fetched {
			return fmt.Errorf("store: the blob %s has %d bytes in the cache, and its tree entry says %d", s, c.size(s), e.Size)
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
			if c.candidateHeld(cands[i]) {
				cands[i] = cands[len(cands)-1]
				cands = cands[:len(cands)-1]
				continue
			}
			i++
		}
		c.mu.Lock()
		if ch, ok := c.inflight[s]; ok {
			c.mu.Unlock()
			select {
			case <-ch:
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}
		batch := []gitpack.SHA{s}
		chs := map[gitpack.SHA]chan struct{}{s: make(chan struct{})}
		c.inflight[s] = chs[s]
		var bytes int64
		ci := 0
		take := func(batch *[]gitpack.SHA, chs map[gitpack.SHA]chan struct{}, bytes *int64) {
			for ; ci < len(cands) && len(*batch) < c.PrefetchN && *bytes < c.PrefetchB; ci++ {
				e := cands[ci]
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
		take(&batch, chs, &bytes)
		if e.Size <= gitpack.MaxObjectBytes && !c.closed.Load() {
			for range c.Pipeline {
				if ci >= len(cands) || !c.acquireBackground() {
					break
				}
				more, mchs, mbytes := []gitpack.SHA(nil), map[gitpack.SHA]chan struct{}{}, int64(0)
				take(&more, mchs, &mbytes)
				if len(more) == 0 {
					<-c.bg
					break
				}
				c.bgWG.Add(1)
				go c.fetchBackground(ctx, more, mchs, mbytes)
			}
		}
		c.mu.Unlock()

		c.BlobMisses.Add(int64(len(batch)))
		var n int
		var err error
		if e.Size > gitpack.MaxObjectBytes {
			n, err = c.fetchLarge(ctx, s, e.Size)
		} else {
			n, err = c.fetchTraced(ctx, batch, bytes, c.releaser(chs))
		}
		c.finish(chs, batch, n)
		if err != nil {
			return err
		}
		fetched = true
	}
}

// releaser returns the function that wakes the readers of one blob of a batch as soon as the blob is stored, and takes
// the blob out of chs, so that finish wakes only the blobs that are left.
func (c *Cache) releaser(chs map[gitpack.SHA]chan struct{}) func(gitpack.SHA) {
	return func(sha gitpack.SHA) {
		c.mu.Lock()
		defer c.mu.Unlock()
		if ch, ok := chs[sha]; ok {
			c.have[sha] = struct{}{}
			delete(c.inflight, sha)
			delete(chs, sha)
			close(ch)
		}
	}
}

func (c *Cache) finish(chs map[gitpack.SHA]chan struct{}, batch []gitpack.SHA, n int) {
	got := map[gitpack.SHA]bool{}
	for _, h := range batch[:n] {
		got[h] = true
	}
	c.mu.Lock()
	for k, ch := range chs {
		if got[k] {
			c.have[k] = struct{}{}
		}
		delete(c.inflight, k)
		close(ch)
	}
	c.mu.Unlock()
}

func (c *Cache) initBackground() {
	c.bgOnce.Do(func() {
		c.bg = make(chan struct{}, max(c.Pipeline, 1))
		c.stop = make(chan struct{})
	})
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
func (c *Cache) fetchBackground(req context.Context, batch []gitpack.SHA, chs map[gitpack.SHA]chan struct{}, bytes int64) {
	defer c.bgWG.Done()
	defer func() { <-c.bg }()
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
	n, _ := c.fetchTraced(ctx, batch, bytes, c.releaser(chs))
	c.finish(chs, batch, n)
}

func (c *Cache) size(s gitpack.SHA) int64 {
	fi, err := os.Stat(c.BlobPath(s))
	if err != nil {
		return -1
	}
	return fi.Size()
}

// streamGroupBytes is the bytes of small blobs that a stream collects before it appends them to a segment.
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
	if bs, ok := c.Store.(BlobStreamBatcher); ok && c.segs != nil && !c.noStream.Load() {
		n, err := c.streamBlobs(ctx, bs, batch, stored)
		if err != nil && n == 0 && len(batch) > 1 && !errors.Is(err, ErrNoBlobStream) {
			n, err = c.streamBlobs(ctx, bs, batch[:1], stored)
		}
		switch {
		case errors.Is(err, ErrNoBlobStream):
			c.noStream.Store(true)
		case err != nil && n > 0:
			return n, nil
		default:
			return n, err
		}
	}
	n := len(batch)
	data, err := c.Store.Blobs(ctx, batch)
	if err != nil && n > 1 {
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
		g.Go(func() error { return c.writeBlob(batch[i], b) })
	}
	if len(small) > 0 {
		wrote, err := c.segs.Put(small)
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

// streamBlobs reads batch through the blob stream and stores each blob in the node cache as it arrives: a blob that a
// segment holds goes in with the blobs that arrived with it, and the first blob goes in at once, so a reader of it does
// not wait for the batch. It returns the number of blobs of the batch, from the first, that it stored.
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
		wrote, err := c.segs.Put(pending)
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
	err := bs.StreamBlobs(ctx, batch, func(sha gitpack.SHA, data []byte) error {
		if got := gitpack.Hash(gitpack.Blob, data); got != sha {
			return fmt.Errorf("store: the blob answered for %s hashes to %s", sha, got)
		}
		if len(data) > SegmentBlobMax {
			if err := flush(); err != nil {
				return err
			}
			if err := c.writeBlob(sha, data); err != nil {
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
	for range 2 {
		if f, err := os.Open(c.BlobPath(s)); err == nil {
			return f, nil
		}
		if c.segs != nil {
			if h, ok := c.segs.Open(s); ok {
				if err := c.publishSegment(s, h); err != nil {
					return nil, err
				}
				return os.Open(c.BlobPath(s))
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
	dir := filepath.Join(c.Dir, "spool")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return createLockedTemp(dir)
}

// Adopt moves the spool file tmp, which holds the blob s, to its place in the node cache.
func (c *Cache) Adopt(tmp *os.File, s gitpack.SHA, size int64) error {
	p := c.BlobPath(s)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), p); err != nil {
		return err
	}
	tier2Written.Add(size)
	return nil
}

// fetchLarge streams a blob over gitpack.MaxObjectBytes into the node cache. The cache file is the blob only after
// the whole stream has the size of its tree entry, or the size that the store gives when size is negative, and the
// hash of its name.
func (c *Cache) fetchLarge(ctx context.Context, s gitpack.SHA, size int64) (int, error) {
	p := c.BlobPath(s)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return 0, err
	}
	tmp, err := createLockedTemp(filepath.Dir(p))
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
	tier2Written.Add(size)
	return 1, nil
}

func (c *Cache) writeBlob(s gitpack.SHA, b []byte) error {
	if got := gitpack.Hash(gitpack.Blob, b); got != s {
		return fmt.Errorf("store: the blob answered for %s hashes to %s", s, got)
	}
	return c.publish(s, int64(len(b)), func(w io.Writer) error {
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

// publish writes the size bytes that fill produces to the file of the blob s, so that the file has its name only when
// it is whole: a file that a crash or a failed fill leaves is never under the name of the blob.
func (c *Cache) publish(s gitpack.SHA, size int64, fill func(io.Writer) error) error {
	p := c.BlobPath(s)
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
			tier2Written.Add(size)
		}
		return err
	}
}

func publishTemp(dir, p string, fill func(io.Writer) error) error {
	tmp, err := createLockedTemp(dir)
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

// createLockedTemp creates a temporary file in dir and holds an exclusive flock on it until the caller closes it. The
// sweep of the cache removes only a temporary file that it can lock, and the kernel drops the lock of a process that
// exits, so a file that the sweep can lock has no live writer. The sweep may remove the file between the create and
// the lock; the writer then starts again.
func createLockedTemp(dir string) (*os.File, error) {
	for {
		f, err := os.CreateTemp(dir, tmpPrefix)
		if err != nil {
			return nil, err
		}
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
			return nil, err
		}
		fi, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		if pi, err := os.Stat(f.Name()); err == nil && os.SameFile(fi, pi) {
			return f, nil
		}
		_ = f.Close()
	}
}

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

// RemoveStrayTemps removes the temporary files that a dead writer left in dir. It keeps every temporary file that it
// cannot lock: a live writer, in this process or another one that shares the cache, holds the lock.
func RemoveStrayTemps(dir string) {
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasPrefix(d.Name(), tmpPrefix) {
			return nil
		}
		f, err := os.Open(p)
		if err != nil {
			return nil
		}
		defer f.Close()
		if syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil {
			_ = os.Remove(p)
		}
		return nil
	})
}

// SeedCacheSize adds the size of the blobs that an earlier process left in dir to Tier2Bytes.
func SeedCacheSize(dir string) {
	var n int64
	_ = filepath.WalkDir(dir, func(_ string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && !strings.HasPrefix(d.Name(), tmpPrefix) {
			if fi, err := d.Info(); err == nil {
				n += fi.Size()
			}
		}
		return nil
	})
	SeedTier2Bytes(n)
}
