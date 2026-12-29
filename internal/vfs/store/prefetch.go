package store

import (
	"context"
	"path"
	"sync"
	"sync/atomic"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
)

const (
	DefaultPrefetchTreeEntries       = DefaultTreeEntries / 4
	DefaultPrefetchBlobBytes   int64 = 1 << 30
	PrefetchBlobMax                  = 64 << 10
	PrefetchRuns                     = 2
	TreePrefetchRuns                 = 1
	PrefetchWorkers                  = 4

	// prefetchLists bounds the prefetches that hold a list of blobs, because one that rests keeps its list and not its slot.
	prefetchLists = 3 * PrefetchRuns

	// A silence of busySilence inside a stream is a sign, not a proof, that the store has much to do. The worker that saw it
	// rests for restFactor times that silence, at most maxRest, so the prefetch asks little of a store that is slow.
	busySilence = time.Second
	restFactor  = 4
	maxRest     = 30 * time.Second
)

type blobSlots struct{ runs, lists chan struct{} }

func newBlobSlots() *blobSlots {
	return &blobSlots{runs: make(chan struct{}, PrefetchRuns), lists: make(chan struct{}, prefetchLists)}
}

var (
	treePrefetchSlots = make(chan struct{}, TreePrefetchRuns)
	blobPrefetchSlots = newBlobSlots()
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

// slotShare holds one slot while at least one worker of a prefetch is active.
type slotShare struct {
	mu     sync.Mutex
	slots  chan struct{}
	active int
}

// enter waits for the slot with mu held: no worker is active then, so none can need mu to leave.
func (s *slotShare) enter(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active == 0 {
		if err := acquireSlot(ctx, s.slots); err != nil {
			return err
		}
	}
	s.active++
	return nil
}

func (s *slotShare) leave() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active--; s.active == 0 {
		releaseSlot(s.slots)
	}
}

// run calls work from n workers until it has no more, and returns the time that they rested together. A worker rests, and
// counts as inactive, after a call that saw a long silence of the store; taken ends the rests. The caller has entered,
// and run leaves for it.
func (s *slotShare) run(ctx context.Context, n int, taken <-chan struct{}, work func() (silence time.Duration, more bool)) time.Duration {
	var wg sync.WaitGroup
	var total atomic.Int64
	s.mu.Lock()
	s.active += n
	s.mu.Unlock()
	for range n {
		wg.Go(func() {
			for ctx.Err() == nil {
				silence, more := work()
				if !more {
					break
				}
				if silence < busySilence {
					continue
				}
				s.leave()
				rested, again := restAfter(ctx, silence, taken)
				total.Add(int64(rested))
				if !again || s.enter(ctx) != nil {
					return
				}
			}
			s.leave()
		})
	}
	s.leave()
	wg.Wait()
	return time.Duration(total.Load())
}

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
	// Rested is the time that the workers rested together after a silence of the store.
	Rested time.Duration
}

type silenceKey struct{}

// noteSilence raises the silence that ctx collects to d.
func noteSilence(ctx context.Context, d time.Duration) {
	if s, ok := ctx.Value(silenceKey{}).(*time.Duration); ok {
		*s = max(*s, d)
	}
}

// restAfter waits as long as a worker rests after a stream with the given silence, and returns that time.
// restAfter reports the time that it rested, and false when it ended because no work is left.
func restAfter(ctx context.Context, silence time.Duration, taken <-chan struct{}) (rested time.Duration, more bool) {
	begin := time.Now()
	t := time.NewTimer(min(restFactor*silence, maxRest))
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	case <-taken:
		return time.Since(begin), false
	}
	return time.Since(begin), true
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

// walkBlobs calls blob once for each content of the cached trees below root, a directory before what is below it. cut
// says that it stopped at maxEntries entries, and gaps that the cache lacks a tree.
func (c *Cache) walkBlobs(ctx context.Context, root gitpack.SHA, maxEntries int, blob func(Entry)) (cut, gaps bool) {
	visited := 0
	seenTree := map[gitpack.SHA]struct{}{root: {}}
	seenBlob := map[gitpack.SHA]struct{}{}
	stack := []gitpack.SHA{root}
	for len(stack) > 0 {
		sha := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		t := c.CachedTree(ctx, sha)
		if t == nil {
			gaps = true
			continue
		}
		if visited += len(t.Entries); visited > maxEntries {
			return true, gaps
		}
		var dirs []gitpack.SHA
		for _, e := range t.Entries {
			switch {
			case e.IsDir():
				if _, dup := seenTree[e.SHA]; !dup {
					seenTree[e.SHA] = struct{}{}
					dirs = append(dirs, e.SHA)
				}
			case e.IsGitlink():
			default:
				if _, dup := seenBlob[e.SHA]; !dup {
					seenBlob[e.SHA] = struct{}{}
					blob(e)
				}
			}
		}
		for i := len(dirs) - 1; i >= 0; i-- {
			stack = append(stack, dirs[i])
		}
	}
	return false, gaps
}

func (c *Cache) collectBlobs(ctx context.Context, root gitpack.SHA, maxEntries int) (classes [3][]prefetchBlob, held int, cut bool) {
	cut, _ = c.walkBlobs(ctx, root, maxEntries, func(e Entry) {
		if e.Size > PrefetchBlobMax {
			return
		}
		if c.candidateHeld(context.Background(), e) {
			held++
			return
		}
		k := prefetchClass(e.Name)
		classes[k] = append(classes[k], prefetchBlob{e.SHA, e.Size})
	})
	return classes, held, cut
}

// background counts work that Close waits for, and returns a context that Close cancels.
func (c *Cache) background(ctx context.Context) (context.Context, func(), error) {
	c.initBackground()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed.Load() {
		return nil, nil, context.Canceled
	}
	c.bgWG.Add(1)
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		select {
		case <-c.stop:
			cancel()
		case <-done:
		}
	}()
	return ctx, func() { close(done); cancel(); c.bgWG.Done() }, nil
}

func (c *Cache) PrefetchBlobs(ctx context.Context, root gitpack.SHA, maxEntries int, maxBytes int64) (BlobPrefetch, error) {
	var out BlobPrefetch
	ctx, end, err := c.background(ctx)
	if err != nil {
		return out, err
	}
	defer end()
	if err := acquireSlot(ctx, c.blobSlots.lists); err != nil {
		return out, err
	}
	defer releaseSlot(c.blobSlots.lists)
	share := &slotShare{slots: c.blobSlots.runs}
	if err := share.enter(ctx); err != nil {
		return out, err
	}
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
	taken := make(chan struct{})
	allTaken := sync.OnceFunc(func() { close(taken) })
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
	work := func() (silence time.Duration, more bool) {
		mu.Lock()
		batch, sizes, chs, n := claim()
		if next == len(list) {
			allTaken()
		}
		mu.Unlock()
		if len(batch) == 0 {
			return 0, false
		}
		c.BlobMisses.Add(int64(len(batch)))
		fl := c.newFlight(ctx, chs)
		got, err := c.fetchTraced(context.WithValue(ctx, silenceKey{}, &silence), batch, n, fl.release)
		fl.finish(batch, got)
		mu.Lock()
		defer mu.Unlock()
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
		return silence, err == nil
	}
	out.Rested = share.run(ctx, PrefetchWorkers, taken, work)
	if firstErr != nil || ctx.Err() != nil {
		out.Complete = false
		if firstErr == nil {
			firstErr = ctx.Err()
		}
	}
	return out, firstErr
}
