package store

import (
	"context"
	"path"
	"sync"
	"sync/atomic"

	"go.majorcontext.com/motte/internal/gitpack"
)

const (
	DefaultPrefetchTreeEntries       = DefaultTreeEntries / 4
	DefaultPrefetchBlobBytes   int64 = 1 << 30
	PrefetchBlobMax                  = 64 << 10
	PrefetchRuns                     = 2
	TreePrefetchRuns                 = 1
	PrefetchWorkers                  = 4
)

var (
	treePrefetchSlots = make(chan struct{}, TreePrefetchRuns)
	blobPrefetchSlots = make(chan struct{}, PrefetchRuns)
)

var prefetchWaiting atomic.Int64

func acquireSlot(ctx context.Context, slots chan struct{}) error {
	select {
	case slots <- struct{}{}:
		return nil
	default:
	}
	prefetchWaiting.Add(1)
	defer prefetchWaiting.Add(-1)
	select {
	case slots <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func releaseSlot(slots chan struct{}) { <-slots }

type TreePrefetch struct {
	Trees, Entries int
	Calls          int
	Complete       bool
}

func (c *Cache) PrefetchTrees(ctx context.Context, root gitpack.SHA, maxEntries int) (TreePrefetch, error) {
	var out TreePrefetch
	if err := acquireSlot(ctx, treePrefetchSlots); err != nil {
		return out, err
	}
	defer releaseSlot(treePrefetchSlots)
	loaded := 0
	if !c.treesCached(ctx, root) {
		out.Calls++
		ts, err := c.firstTrees(ctx, root, maxEntries)
		if err != nil {
			return out, err
		}
		for _, t := range ts {
			c.Trees.put(t)
			loaded += len(t.Entries)
		}
	}
	seen := map[gitpack.SHA]struct{}{root: {}}
	stack := []gitpack.SHA{root}
	for len(stack) > 0 {
		if out.Entries >= maxEntries {
			return out, nil
		}
		if err := ctx.Err(); err != nil {
			return out, err
		}
		sha := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		t := c.CachedTree(ctx, sha)
		if t == nil {
			if loaded >= maxEntries {
				return out, nil
			}
			out.Calls++
			var err error
			var n int
			if t, n, err = c.treeBulk(ctx, sha, maxEntries-loaded); err != nil {
				return out, err
			}
			loaded += n
		}
		out.Trees++
		out.Entries += len(t.Entries)
		for i := len(t.Entries) - 1; i >= 0; i-- {
			e := t.Entries[i]
			if !e.IsDir() {
				continue
			}
			if _, dup := seen[e.SHA]; dup {
				continue
			}
			seen[e.SHA] = struct{}{}
			stack = append(stack, e.SHA)
		}
	}
	out.Complete = true
	return out, nil
}

// TreeIndexer is a store that serves the trees of a commit as one checked object.
type TreeIndexer interface {
	TreeIndex(ctx context.Context, root gitpack.SHA, maxEntries int) ([]*Tree, error)
}

// firstTrees reads the trees below root from the index when the store has one that holds at most maxEntries entries,
// and in bulk otherwise.
func (c *Cache) firstTrees(ctx context.Context, root gitpack.SHA, maxEntries int) ([]*Tree, error) {
	if ix, ok := c.Store.(TreeIndexer); ok {
		ts, err := ix.TreeIndex(ctx, root, maxEntries)
		if err == nil {
			return ts, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	return c.bulkTrees(ctx, root, maxEntries)
}

func (c *Cache) treesCached(ctx context.Context, root gitpack.SHA) bool {
	seen := map[gitpack.SHA]struct{}{root: {}}
	stack := []gitpack.SHA{root}
	for len(stack) > 0 {
		sha := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		t := c.CachedTree(ctx, sha)
		if t == nil || ctx.Err() != nil {
			return false
		}
		for _, e := range t.Entries {
			if _, dup := seen[e.SHA]; e.IsDir() && !dup {
				seen[e.SHA] = struct{}{}
				stack = append(stack, e.SHA)
			}
		}
	}
	return true
}

type BlobPrefetch struct {
	Blobs    int
	Bytes    int64
	Held     int
	Complete bool
}

type prefetchBlob struct {
	sha  gitpack.SHA
	size int64
}

func prefetchClass(name string) int {
	if name == "package.json" {
		return 0
	}
	switch path.Ext(name) {
	case ".json", ".js", ".cjs", ".mjs":
		return 1
	}
	return 2
}

func (c *Cache) collectBlobs(ctx context.Context, root gitpack.SHA, maxEntries int) (classes [3][]prefetchBlob, held int, cut bool) {
	visited := 0
	seenTree := map[gitpack.SHA]struct{}{root: {}}
	seenBlob := map[gitpack.SHA]struct{}{}
	stack := []gitpack.SHA{root}
	for len(stack) > 0 {
		sha := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		t := c.CachedTree(ctx, sha)
		if t == nil {
			continue
		}
		if visited += len(t.Entries); visited > maxEntries {
			cut = true
			break
		}
		var dirs []gitpack.SHA
		for _, e := range t.Entries {
			switch {
			case e.IsDir():
				if _, dup := seenTree[e.SHA]; !dup {
					seenTree[e.SHA] = struct{}{}
					dirs = append(dirs, e.SHA)
				}
			case e.IsGitlink() || e.Size > PrefetchBlobMax:
			default:
				if _, dup := seenBlob[e.SHA]; dup {
					continue
				}
				seenBlob[e.SHA] = struct{}{}
				if c.candidateHeld(context.Background(), e) {
					held++
					continue
				}
				k := prefetchClass(e.Name)
				classes[k] = append(classes[k], prefetchBlob{e.SHA, e.Size})
			}
		}
		for i := len(dirs) - 1; i >= 0; i-- {
			stack = append(stack, dirs[i])
		}
	}
	return classes, held, cut
}

func (c *Cache) PrefetchBlobs(ctx context.Context, root gitpack.SHA, maxEntries int, maxBytes int64) (BlobPrefetch, error) {
	var out BlobPrefetch
	c.initBackground()
	c.mu.Lock()
	if c.closed.Load() {
		c.mu.Unlock()
		return out, context.Canceled
	}
	c.bgWG.Add(1)
	c.mu.Unlock()
	defer c.bgWG.Done()
	ctx, cancel := context.WithCancel(ctx)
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
	if err := acquireSlot(ctx, blobPrefetchSlots); err != nil {
		return out, err
	}
	defer releaseSlot(blobPrefetchSlots)
	classes, held, cut := c.collectBlobs(ctx, root, maxEntries)
	out.Held = held
	out.Complete = !cut
	var list []prefetchBlob
	var total int64
	for _, cl := range classes {
		for _, b := range cl {
			if total+b.size > maxBytes {
				out.Complete = false
				break
			}
			total += b.size
			list = append(list, b)
		}
	}
	var mu sync.Mutex
	next := 0
	var firstErr error
	claim := func() ([]gitpack.SHA, []int64, map[gitpack.SHA]chan struct{}, int64) {
		c.mu.Lock()
		defer c.mu.Unlock()
		var batch []gitpack.SHA
		var sizes []int64
		chs := map[gitpack.SHA]chan struct{}{}
		var n int64
		for ; next < len(list) && len(batch) < c.PrefetchN; next++ {
			b := list[next]
			_, have := c.have[b.sha]
			_, flying := c.inflight[b.sha]
			if have || flying {
				continue
			}
			alone := b.size > c.PrefetchB
			if alone && len(batch) > 0 || !alone && n+b.size > c.PrefetchB {
				break
			}
			ch := make(chan struct{})
			chs[b.sha] = ch
			c.inflight[b.sha] = ch
			batch = append(batch, b.sha)
			sizes = append(sizes, b.size)
			n += b.size
			if alone {
				next++
				break
			}
		}
		return batch, sizes, chs, n
	}
	var wg sync.WaitGroup
	for range PrefetchWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				mu.Lock()
				batch, sizes, chs, n := claim()
				mu.Unlock()
				if len(batch) == 0 {
					return
				}
				c.BlobMisses.Add(int64(len(batch)))
				fl := c.newFlight(ctx, chs)
				got, err := c.fetchTraced(ctx, batch, n, fl.release)
				fl.finish(batch, got)
				mu.Lock()
				out.Blobs += got
				if got < len(batch) {
					out.Complete = false
				}
				for _, z := range sizes[:got] {
					out.Bytes += z
				}
				if err != nil && firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				if err != nil {
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil || ctx.Err() != nil {
		out.Complete = false
		if firstErr == nil {
			firstErr = ctx.Err()
		}
	}
	return out, firstErr
}
