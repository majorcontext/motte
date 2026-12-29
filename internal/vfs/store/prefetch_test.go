package store_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
)

type memStore struct {
	store.Store
	trees   map[gitpack.SHA]*store.Tree
	blobs   map[gitpack.SHA][]byte
	mu      sync.Mutex
	calls   int
	batches [][]gitpack.SHA
	refuse  bool
	onBlobs func()
	single  bool
}

func newMemStore() *memStore {
	return &memStore{trees: map[gitpack.SHA]*store.Tree{}, blobs: map[gitpack.SHA][]byte{}}
}

func (m *memStore) file(name, body string) store.Entry {
	e := store.Entry{Name: name, Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, []byte(body)), Size: int64(len(body))}
	m.blobs[e.SHA] = []byte(body)
	return e
}

func (m *memStore) dir(name string, es ...store.Entry) store.Entry {
	sha := gitpack.Hash(gitpack.Tree, store.EncodeTree(es))
	m.trees[sha] = store.NewTree(sha, es)
	return store.Entry{Name: name, Mode: 0o40000, SHA: sha}
}

func (m *memStore) TreeBulk(_ context.Context, sha gitpack.SHA, maxEntries int) ([]*store.Tree, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	if m.refuse {
		return nil, errors.New("the store is not reachable")
	}
	var out []*store.Tree
	for queue, total := []gitpack.SHA{sha}, 0; len(queue) > 0 && (len(out) == 0 || total < maxEntries); queue = queue[1:] {
		t := m.trees[queue[0]]
		out, total = append(out, t), total+len(t.Entries)
		for _, e := range t.Entries {
			if e.IsDir() {
				queue = append(queue, e.SHA)
			}
		}
	}
	return out, nil
}

func (m *memStore) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	if m.onBlobs != nil {
		m.onBlobs()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.refuse {
		return nil, errors.New("the store is not reachable")
	}
	if m.single && len(shas) > 1 {
		return nil, errors.New("the batch is refused")
	}
	m.batches = append(m.batches, append([]gitpack.SHA(nil), shas...))
	out := make([][]byte, len(shas))
	for i, h := range shas {
		out[i] = m.blobs[h]
	}
	return out, nil
}

func layerOf(m *memStore) gitpack.SHA {
	var pkgs []store.Entry
	for i := range 3 {
		lib := m.dir("lib", m.file("a.js", fmt.Sprintf("a %d", i)))
		pkgs = append(pkgs, m.dir(fmt.Sprintf("p%d", i), m.file("README.md", fmt.Sprintf("readme %d", i)), m.file("index.js", fmt.Sprintf("index %d", i)), m.file("package.json", fmt.Sprintf(`{"n":%d}`, i)), lib))
	}
	return m.dir("", append(pkgs, m.file("big.bin", strings.Repeat("x", store.PrefetchBlobMax+1)))...).SHA
}

func prefetchCache(t *testing.T, st store.Store, dir string, trees *store.TreeCache) *store.Cache {
	t.Helper()
	c := store.NewCache(st, dir)
	c.Trees = trees
	if err := c.UseSegments(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestPrefetchTreesReadsTheWholeTreeOnceAndStopsAtTheEntryLimit(t *testing.T) {
	t.Parallel()
	m := newMemStore()
	root := layerOf(m)
	c := prefetchCache(t, m, t.TempDir(), store.NewTreeCache(store.DefaultTreeEntries))
	if got, err := c.PrefetchTrees(t.Context(), root, store.DefaultPrefetchTreeEntries); err != nil || got.Calls != 1 || got.Trees != 7 || !got.Complete {
		t.Fatalf("prefetch = %+v, %v, want 7 trees in 1 call", got, err)
	}
	m.refuse = true
	if got, err := c.PrefetchTrees(t.Context(), root, store.DefaultPrefetchTreeEntries); err != nil || got.Calls != 0 {
		t.Errorf("a prefetch of a held tree = %+v, %v, want no call", got, err)
	}
	m2 := newMemStore()
	if got, err := prefetchCache(t, m2, t.TempDir(), store.NewTreeCache(store.DefaultTreeEntries)).PrefetchTrees(t.Context(), layerOf(m2), 4); err != nil || got.Complete {
		t.Errorf("a prefetch past the limit = %+v, %v, want incomplete", got, err)
	}
}

func TestPrefetchBlobsFetchesSmallBlobsPackageJSONFirstUpToTheByteLimitAndNoneTheCacheHolds(t *testing.T) {
	t.Parallel()
	m := newMemStore()
	root := layerOf(m)
	dir, trees := t.TempDir(), store.NewTreeCache(store.DefaultTreeEntries)
	c := prefetchCache(t, m, dir, trees)
	if _, err := c.PrefetchTrees(t.Context(), root, store.DefaultPrefetchTreeEntries); err != nil {
		t.Fatal(err)
	}
	if got, err := c.PrefetchBlobs(t.Context(), root, store.DefaultPrefetchTreeEntries, 20); err != nil || got.Complete || got.Blobs != 2 || len(m.batches) != 1 {
		t.Fatalf("a 20 byte limit: %+v, %v, batches %d, want the first 2 package.json files", got, err, len(m.batches))
	}
	for _, h := range m.batches[0] {
		if !strings.HasPrefix(string(m.blobs[h]), `{"n"`) {
			t.Errorf("the blob %q came before every package.json", m.blobs[h])
		}
	}
	if got, err := c.PrefetchBlobs(t.Context(), root, store.DefaultPrefetchTreeEntries, store.DefaultPrefetchBlobBytes); err != nil || !got.Complete || got.Blobs != 10 || got.Held != 2 {
		t.Fatalf("prefetch = %+v, %v, want the other 10 small blobs and 2 held", got, err)
	}
	for h, b := range m.blobs {
		if c.HasBlob(h) != (len(b) <= store.PrefetchBlobMax) {
			t.Errorf("blob of %d bytes: held %v", len(b), c.HasBlob(h))
		}
	}
	m.refuse, m.batches = true, nil
	second := prefetchCache(t, m, dir, trees)
	if got, err := second.PrefetchBlobs(t.Context(), root, store.DefaultPrefetchTreeEntries, store.DefaultPrefetchBlobBytes); err != nil || got.Blobs != 0 || got.Held != 12 || len(m.batches) != 0 {
		t.Errorf("a prefetch over a node cache that holds the blobs = %+v, %v, want 12 held and no call", got, err)
	}
}

func TestPrefetchRunsAtMostTwoBlobPrefetchesInAProcess(t *testing.T) {
	const runs = store.PrefetchRuns + 2
	var entered atomic.Int64
	gate := make(chan struct{})
	var wg sync.WaitGroup
	base := store.PrefetchWaiting()
	for i := range runs {
		m := newMemStore()
		root := m.dir("", m.file("package.json", fmt.Sprint(i))).SHA
		m.onBlobs = func() { entered.Add(1); <-gate }
		c := prefetchCache(t, m, t.TempDir(), store.NewTreeCache(store.DefaultTreeEntries))
		if _, err := c.PrefetchTrees(t.Context(), root, 100); err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.PrefetchBlobs(t.Context(), root, 100, 1<<20); err != nil {
				t.Error(err)
			}
		}()
	}
	for entered.Load() < store.PrefetchRuns || store.PrefetchWaiting()-base < runs-store.PrefetchRuns {
		runtime.Gosched()
	}
	if got := entered.Load(); got != store.PrefetchRuns {
		t.Errorf("%d prefetches read at once, want %d", got, store.PrefetchRuns)
	}
	close(gate)
	wg.Wait()
}

func TestPrefetchBlobsReportsASkippedBlobAndStopsCollectingAtTheEntryLimit(t *testing.T) {
	t.Parallel()
	m := newMemStore()
	root := layerOf(m)
	m.single = true
	c := prefetchCache(t, m, t.TempDir(), store.NewTreeCache(store.DefaultTreeEntries))
	if _, err := c.PrefetchTrees(t.Context(), root, store.DefaultPrefetchTreeEntries); err != nil {
		t.Fatal(err)
	}
	if got, err := c.PrefetchBlobs(t.Context(), root, 4, store.DefaultPrefetchBlobBytes); err != nil || got.Blobs != 0 || got.Held != 0 || got.Complete {
		t.Errorf("a walk limited to the root tree = %+v, %v, want no blob and an incomplete run", got, err)
	}
	if got, err := c.PrefetchBlobs(t.Context(), root, store.DefaultPrefetchTreeEntries, store.DefaultPrefetchBlobBytes); err != nil || got.Complete || got.Blobs != 1 {
		t.Errorf("a batch that fell back to its first blob = %+v, %v, want 1 blob and an incomplete run", got, err)
	}
}

type indexStore struct {
	*memStore
	err     error
	indexed int
}

func (s *indexStore) TreeIndex(ctx context.Context, root gitpack.SHA, _ int) ([]*store.Tree, error) {
	s.indexed++
	if s.err != nil {
		return nil, s.err
	}
	ts, err := s.memStore.TreeBulk(ctx, root, 1<<20)
	s.memStore.calls--
	return ts, err
}

func TestPrefetchTreesReadsTheIndexAndFallsBackToBulkWhenItFails(t *testing.T) {
	t.Parallel()
	for name, failure := range map[string]error{"index": nil, "no index": errors.New("no index")} {
		m := newMemStore()
		root := m.dir("", m.dir("a", m.file("x", "1")), m.dir("b", m.file("y", "2")))
		st := &indexStore{memStore: m, err: failure}
		c := store.NewCache(st, t.TempDir())
		got, err := c.PrefetchTrees(t.Context(), root.SHA, 1000)
		if err != nil || !got.Complete || got.Trees != 3 || st.indexed != 1 {
			t.Fatalf("%s: prefetch = %+v, %v, index calls %d", name, got, err, st.indexed)
		}
		if bulk := m.calls; (failure == nil) != (bulk == 0) {
			t.Fatalf("%s: %d bulk calls, want none exactly when the index served", name, bulk)
		}
	}
}

// TestPrefetchBlobsGoesPastABlobThatFillsABatchAlone: a blob over the byte limit of a batch left every worker with an
// empty batch, so the blobs after it were never read and the run still reported itself complete.
func TestPrefetchBlobsGoesPastABlobThatFillsABatchAlone(t *testing.T) {
	t.Parallel()
	m := newMemStore()
	root := m.dir("", m.file("a", "aa"), m.file("b", strings.Repeat("b", 30)), m.file("c", "cc"), m.file("d", "dd")).SHA
	c := prefetchCache(t, m, t.TempDir(), store.NewTreeCache(store.DefaultTreeEntries))
	c.PrefetchB = 10
	if _, err := c.PrefetchTrees(t.Context(), root, store.DefaultPrefetchTreeEntries); err != nil {
		t.Fatal(err)
	}
	if got, err := c.PrefetchBlobs(t.Context(), root, store.DefaultPrefetchTreeEntries, store.DefaultPrefetchBlobBytes); err != nil || !got.Complete || got.Blobs != 4 {
		t.Errorf("prefetch = %+v, %v, want the 4 blobs and a complete run", got, err)
	}
}

// busyStream is silent for the time of pause before the second blob of each stream, as a slow service is.
type busyStream struct {
	*memStore
	pause  func()
	starts []time.Duration
	begin  time.Time
}

func (s *busyStream) StreamBlobs(_ context.Context, shas []gitpack.SHA, fn func(gitpack.SHA, []byte) error) error {
	s.mu.Lock()
	s.starts = append(s.starts, time.Since(s.begin))
	s.mu.Unlock()
	for i, h := range shas {
		if i == 1 {
			s.pause()
		}
		if err := fn(h, s.blobs[h]); err != nil {
			return err
		}
	}
	return nil
}

func TestPrefetchBlobsRestsWhileTheStoreIsBusy(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ silence, want time.Duration }{{900 * time.Millisecond, 900 * time.Millisecond}, {2 * time.Second, 10 * time.Second}, {20 * time.Second, 50 * time.Second}} {
		dir := t.TempDir()
		synctest.Test(t, func(t *testing.T) {
			m, c, root := busyPrefetch(t, dir, 2*(store.PrefetchWorkers+1), func() { time.Sleep(tc.silence) })
			got, err := c.PrefetchBlobs(t.Context(), root, store.DefaultPrefetchTreeEntries, store.DefaultPrefetchBlobBytes)
			if err != nil || !got.Complete || len(m.starts) != store.PrefetchWorkers+1 {
				t.Fatalf("prefetch = %+v, %v in %d streams", got, err, len(m.starts))
			}
			if last := m.starts[store.PrefetchWorkers]; last != tc.want {
				t.Errorf("after a silence of %v the next stream started at %v, want %v", tc.silence, last, tc.want)
			}
		})
	}
}

func busyPrefetch(t *testing.T, dir string, blobs int, pause func()) (*busyStream, *store.Cache, gitpack.SHA) {
	m := &busyStream{memStore: newMemStore(), pause: pause, begin: time.Now()}
	var files []store.Entry
	for i := range blobs {
		files = append(files, m.file(fmt.Sprint("f", i), fmt.Sprint("file ", i)))
	}
	root := m.dir("", files...).SHA
	c := prefetchCache(t, m, dir, store.NewTreeCache(store.DefaultTreeEntries))
	store.ShareNewPrefetchSlots(c)
	c.PrefetchN = 2
	if _, err := c.PrefetchTrees(t.Context(), root, store.DefaultPrefetchTreeEntries); err != nil {
		t.Fatal(err)
	}
	return m, c, root
}

func TestARestOfAPrefetchEndsWhenNoBlobIsLeft(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		var streams atomic.Int64
		_, c, root := busyPrefetch(t, dir, 2*(store.PrefetchWorkers+1), func() {
			if streams.Add(1) == 1 {
				time.Sleep(3 * time.Second)
				return
			}
			time.Sleep(2 * time.Second)
		})
		begin := time.Now()
		got, err := c.PrefetchBlobs(t.Context(), root, store.DefaultPrefetchTreeEntries, store.DefaultPrefetchBlobBytes)
		// Three workers stop at 2 s and one at 3 s; the first to wake at 10 s takes the last batch, which ends at 12 s.
		if took := time.Since(begin); err != nil || took != 12*time.Second || got.Rested != 3*8*time.Second+7*time.Second {
			t.Errorf("prefetch = %+v, %v after %v, want 31 s of rest and the end at 12 s", got, err, took)
		}
	})
}

func TestARestOfAPrefetchEndsWithItsMount(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		_, c, root := busyPrefetch(t, dir, 2*(store.PrefetchWorkers+1), func() { time.Sleep(2 * time.Second) })
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		got, err := c.PrefetchBlobs(ctx, root, store.DefaultPrefetchTreeEntries, store.DefaultPrefetchBlobBytes)
		if err == nil || got.Rested != store.PrefetchWorkers*time.Second {
			t.Errorf("prefetch = %+v, %v, want 1 s of rest for each worker", got, err)
		}
	})
}

func TestAPrefetchThatRestsGivesItsSlotToAnotherMount(t *testing.T) {
	t.Parallel()
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	synctest.Test(t, func(t *testing.T) {
		_, c, root := busyPrefetch(t, dirs[store.PrefetchRuns], 4, func() {})
		caches := []*store.Cache{c}
		var runs []func()
		var wg sync.WaitGroup
		for _, dir := range dirs[:store.PrefetchRuns] {
			_, c, root := busyPrefetch(t, dir, 2*(store.PrefetchWorkers+1), func() { time.Sleep(5 * time.Second) })
			caches = append(caches, c)
			runs = append(runs, func() {
				if _, err := c.PrefetchBlobs(t.Context(), root, store.DefaultPrefetchTreeEntries, store.DefaultPrefetchBlobBytes); err != nil {
					t.Error(err)
				}
			})
		}
		store.ShareNewPrefetchSlots(caches...)
		for _, run := range runs {
			wg.Go(run)
		}
		time.Sleep(time.Second)
		begin := time.Now()
		if _, err := c.PrefetchBlobs(t.Context(), root, store.DefaultPrefetchTreeEntries, store.DefaultPrefetchBlobBytes); err != nil {
			t.Error(err)
		}
		if took := time.Since(begin); took != 4*time.Second {
			t.Errorf("the prefetch of a third mount ended after %v, want 4 s, when the first two begin to rest", took)
		}
		wg.Wait()
	})
}
