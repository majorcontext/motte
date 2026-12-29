package store_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
)

type wrongBlobs struct{ store.Store }

func (wrongBlobs) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	out := make([][]byte, len(shas))
	for i := range out {
		out[i] = []byte("not the blob")
	}
	return out, nil
}

// TestCacheRefusesABlobWhoseHashDiffers: the node cache is keyed by SHA and shared by all workspaces, so a blob that
// the store answers under the wrong SHA must not enter it.
func TestCacheRefusesABlobWhoseHashDiffers(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c := store.NewCache(wrongBlobs{}, dir)
	want := gitpack.Hash(gitpack.Blob, []byte("the blob"))
	if p, err := c.Blob(t.Context(), store.Entry{SHA: want, Size: 8}, nil); err == nil {
		t.Fatalf("Blob = %s, want an error", p)
	}
	if c.HasBlob(want) {
		t.Error("the cache holds the blob under the wrong content")
	}
	if es, _ := os.ReadDir(dir); len(es) != 0 {
		t.Errorf("the cache directory holds %d entries", len(es))
	}
}

type goodBlobs struct{ store.Store }

func (goodBlobs) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	out := make([][]byte, len(shas))
	for i := range out {
		out[i] = []byte("the blob")
	}
	return out, nil
}

type streamBlobs struct {
	store.Store
	body []byte
}

func (b streamBlobs) OpenBlob(context.Context, gitpack.SHA) (int64, io.ReadCloser, error) {
	return int64(len(b.body)), io.NopCloser(bytes.NewReader(b.body)), nil
}

// TestCacheStreamsABlobOverTheMemoryLimitToItsFile: Blobs refuses a blob over 16 MiB, so the cache reads it as a
// stream, and, as for any blob, a body that does not hash to the name leaves nothing in the cache.
func TestCacheStreamsABlobOverTheMemoryLimitToItsFile(t *testing.T) {
	t.Parallel()
	big := bytes.Repeat([]byte("large "), gitpack.MaxObjectBytes/6+1)
	e := store.Entry{SHA: gitpack.Hash(gitpack.Blob, big), Size: int64(len(big))}
	c := store.NewCache(streamBlobs{body: append([]byte("x"), big[1:]...)}, t.TempDir())
	if p, err := c.Blob(t.Context(), e, nil); err == nil || c.HasBlob(e.SHA) {
		t.Fatalf("Blob of other bytes = %s, %v, want an error and an empty cache", p, err)
	}
	c = store.NewCache(streamBlobs{body: big}, t.TempDir())
	p, err := c.Blob(t.Context(), e, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(p); !bytes.Equal(got, big) {
		t.Errorf("the cache file has %d bytes, want the blob of %d", len(got), len(big))
	}
	if _, err := c.ReadBlob(t.Context(), e); err == nil {
		t.Error("a blob over 16 MiB that the cache holds was read into memory")
	}
}

func TestCacheRefetchesABlobFileOfTheWrongSize(t *testing.T) {
	t.Parallel()
	c := store.NewCache(goodBlobs{}, t.TempDir())
	e := store.Entry{SHA: gitpack.Hash(gitpack.Blob, []byte("the blob")), Size: 8}
	if err := os.MkdirAll(filepath.Dir(c.BlobPath(e.SHA)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(c.BlobPath(e.SHA), []byte("the"), 0o644); err != nil {
		t.Fatal(err)
	}
	p, err := c.Blob(t.Context(), e, nil)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(p); string(b) != "the blob" {
		t.Errorf("the cache served %q", b)
	}
	if _, err := c.Blob(t.Context(), store.Entry{SHA: e.SHA, Size: 9}, nil); err == nil {
		t.Error("a tree entry of another size than the blob was served")
	}
}

func TestRemoveStrayTemps(t *testing.T) {
	t.Parallel()
	dir := filepath.Join(t.TempDir(), "ab")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{".tmp-123": "half", ".tmp-now": "writing", "cdef": "blob"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(filepath.Join(dir, ".tmp-123"), old, old); err != nil {
		t.Fatal(err)
	}
	store.RemoveStrayTemps(filepath.Dir(dir))
	if _, err := os.Stat(filepath.Join(dir, ".tmp-123")); err == nil {
		t.Error("the stray temporary file of an earlier process stays")
	}
	if _, err := os.Stat(filepath.Join(dir, ".tmp-now")); err != nil {
		t.Error("the sweep removed a temporary file that this process may be writing")
	}
	if _, err := os.Stat(filepath.Join(dir, "cdef")); err != nil {
		t.Error(err)
	}
}

func TestRemoveStrayTempsOfAMissingDirectoryIsANoOp(t *testing.T) {
	t.Parallel()
	store.RemoveStrayTemps(filepath.Join(t.TempDir(), "absent"))
}

const publisherEnv = "MOTTE_TEST_PUBLISHER"

func init() {
	if spec := os.Getenv(publisherEnv); spec != "" {
		st, es := crashStore()
		c := store.NewCache(st, spec)
		_, _ = c.Blob(context.Background(), es[0], func(yield func(store.Entry) bool) {
			for _, e := range es[1:] {
				yield(e)
			}
		})
		os.Exit(0)
	}
}

// TestACrashMidWriteLeavesNothingUnderTheNameOfABlob: a half file under the name of a blob would be served
// to every workspace of the node, so the name must appear only when the whole blob is on disk.
type crashBlobs struct {
	store.Store
	blobs map[gitpack.SHA][]byte
}

func (s crashBlobs) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	out := make([][]byte, len(shas))
	for i, h := range shas {
		out[i] = s.blobs[h]
	}
	return out, nil
}

func crashStore() (crashBlobs, []store.Entry) {
	st := crashBlobs{blobs: map[gitpack.SHA][]byte{}}
	var es []store.Entry
	for i := range 32 {
		body := bytes.Repeat([]byte{byte(i)}, 4<<20)
		sha := gitpack.Hash(gitpack.Blob, body)
		st.blobs[sha] = body
		es = append(es, store.Entry{Mode: 0o100644, SHA: sha, Size: int64(len(body))})
	}
	return st, es
}

// TestACrashMidBatchLeavesNothingTornUnderTheNameOfABlob: a cache whose process dies while it writes the files of a batch
// must leave only whole blobs under their names.
func TestACrashMidBatchLeavesNothingTornUnderTheNameOfABlob(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cmd := testcount.Command(t, os.Args[0])
	cmd.Env = append(os.Environ(), publisherEnv+"="+dir)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	inFlight := func() bool {
		found := false
		_ = filepath.WalkDir(dir, func(_ string, d os.DirEntry, err error) error {
			found = found || err == nil && !d.IsDir() && strings.HasPrefix(d.Name(), ".tmp-")
			return nil
		})
		return found
	}
	for !inFlight() {
		select {
		case <-exited:
			t.Skip("the child ended before a write was seen")
		case <-time.After(100 * time.Microsecond): //lint:allow wallclock a wait for another process
		}
	}
	_ = cmd.Process.Kill()
	if err := <-exited; err == nil {
		t.Skip("the child ended before the kill")
	}
	st, _ := crashStore()
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || strings.HasPrefix(d.Name(), ".tmp-") {
			return nil
		}
		sha, _ := gitpack.ParseSHA(filepath.Base(filepath.Dir(p)) + d.Name())
		if body, err := os.ReadFile(p); err != nil || !bytes.Equal(body, st.blobs[sha]) {
			t.Errorf("%s holds %d bytes that are not its blob", p, len(body))
		}
		return nil
	})
}

type gateBlobs struct {
	store.Store
	blobs  map[gitpack.SHA][]byte
	first  gitpack.SHA
	hang   bool
	calls  atomic.Int64
	second chan struct{}
	once   sync.Once
	alone  atomic.Bool
}

func (s *gateBlobs) Blobs(ctx context.Context, shas []gitpack.SHA) ([][]byte, error) {
	s.calls.Add(1)
	if len(shas) > 5 {
		s.alone.Store(true)
	}
	switch {
	case shas[0] != s.first && s.hang:
		<-ctx.Done()
		return nil, ctx.Err()
	case shas[0] != s.first:
		s.once.Do(func() { close(s.second) })
	case !s.hang:
		select {
		case <-s.second:
		case <-time.After(time.Minute): //lint:allow wallclock this runs in the synctest bubble of the test that uses it
			s.alone.Store(true)
		}
	}
	out := make([][]byte, len(shas))
	for i, h := range shas {
		out[i] = s.blobs[h]
	}
	return out, nil
}

func pipelineFixture(t *testing.T, hang bool) (*store.Cache, *gateBlobs, func(yield func(store.Entry) bool)) {
	st := &gateBlobs{blobs: map[gitpack.SHA][]byte{}, hang: hang, second: make(chan struct{})}
	var es []store.Entry
	for i := range 100 {
		body := []byte(fmt.Sprintf("file %d", i))
		sha := gitpack.Hash(gitpack.Blob, body)
		st.blobs[sha] = body
		es = append(es, store.Entry{Name: fmt.Sprint(i), Mode: 0o100644, SHA: sha, Size: int64(len(body))})
	}
	st.first = es[0].SHA
	c := store.NewCache(st, t.TempDir())
	c.PrefetchN, c.PrefetchB, c.Pipeline = 10, 25, 2
	return c, st, func(yield func(store.Entry) bool) {
		for _, e := range es[1:] {
			if !yield(e) {
				return
			}
		}
	}
}

// TestAMissReadsTheNextBatchesWhileItReadsItsOwn: a walk over many files needs one batch after the other, so the cache
// must ask for the batches that follow the batch of a miss before the first one has come back.
func TestAMissReadsTheNextBatchesWhileItReadsItsOwn(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, st, next := pipelineFixture(t, false)
		if _, err := c.Blob(t.Context(), store.Entry{SHA: st.first, Size: int64(len("file 0"))}, next); err != nil {
			t.Fatal(err)
		}
		if st.alone.Load() {
			t.Error("the first batch was read alone: no later batch was asked for while it was read")
		}
		_ = c.Close()
	})
}

// TestClosingTheCacheEndsTheBatchesThatStillRun: a build that ends must not leave reads of the store running, and a miss
// starts at most Pipeline of them: the bubble of the test ends only when Close has ended them all.
func TestClosingTheCacheEndsTheBatchesThatStillRun(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, st, next := pipelineFixture(t, true)
		if _, err := c.Blob(t.Context(), store.Entry{SHA: st.first, Size: int64(len("file 0"))}, next); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := st.calls.Load(); got != 3 {
			t.Errorf("a miss made %d store calls, want its own and 2 in the background", got)
		}
		_ = c.Close()
	})
}

type fakeStream struct {
	store.Store
	blobs   map[gitpack.SHA][]byte
	failAt  int
	failErr error
	streams atomic.Int64
	batches atomic.Int64
	corrupt bool
	hold    chan struct{}
}

func (s *fakeStream) StreamBlobs(_ context.Context, shas []gitpack.SHA, fn func(gitpack.SHA, []byte) error) error {
	s.streams.Add(1)
	for i, h := range shas {
		if s.hold != nil && i == 1 {
			<-s.hold
		}
		if s.failErr != nil && i == s.failAt {
			return s.failErr
		}
		data := s.blobs[h]
		if s.corrupt {
			data = []byte("not the blob")
		}
		if err := fn(h, data); err != nil {
			return err
		}
	}
	return nil
}

func (s *fakeStream) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	s.batches.Add(1)
	out := make([][]byte, len(shas))
	for i, h := range shas {
		out[i] = s.blobs[h]
	}
	return out, nil
}

// TestACacheStoresTheBlobsOfAStreamAsTheyArriveAndFallsBackToTheBatch: the daemon reads a batch through the stream when
// the service has it, so the blobs before a failure stay stored and a blob that does not hash to its name is refused,
// and an older service without the route must still serve through the batch route, once found out.
func TestACacheStoresTheBlobsOfAStreamAsTheyArriveAndFallsBackToTheBatch(t *testing.T) {
	t.Parallel()
	mk := func(st *fakeStream) (*store.Cache, []store.Entry) {
		var es []store.Entry
		st.blobs = map[gitpack.SHA][]byte{}
		for i := range 8 {
			body := []byte(fmt.Sprintf("file %d", i))
			sha := gitpack.Hash(gitpack.Blob, body)
			st.blobs[sha] = body
			es = append(es, store.Entry{Name: fmt.Sprint(i), Mode: 0o100644, SHA: sha, Size: int64(len(body))})
		}
		c := store.NewCache(st, t.TempDir())
		if err := c.UseSegments(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		return c, es
	}
	rest := func(es []store.Entry) func(func(store.Entry) bool) {
		return func(yield func(store.Entry) bool) {
			for _, e := range es[1:] {
				if !yield(e) {
					return
				}
			}
		}
	}
	st := &fakeStream{failAt: 3, failErr: errors.New("connection reset"), hold: make(chan struct{})}
	c, es := mk(st)
	if _, err := c.Blob(t.Context(), es[0], rest(es)); err != nil {
		t.Fatalf("a stream that fails after 3 blobs failed the read of the first: %v", err)
	}
	if c.HasBlob(es[1].SHA) {
		t.Fatal("a read returned after the stream gave the blobs that it waits for")
	}
	reader := store.NewCache(st, c.Dir)
	if err := reader.UseSegments(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	close(st.hold)
	_ = c.Close()
	for i, e := range es {
		if reader.HasBlob(e.SHA) != (i < 3) {
			t.Errorf("blob %d held = %v after a stream that failed at 3", i, !(i < 3))
		}
	}
	st = &fakeStream{corrupt: true}
	c, es = mk(st)
	if _, err := c.Blob(t.Context(), es[0], rest(es)); err == nil || c.HasBlob(es[0].SHA) {
		t.Errorf("a stream of other bytes was stored: %v", err)
	}
	st = &fakeStream{failAt: 0, failErr: store.ErrNoBlobStream}
	c, es = mk(st)
	c.PrefetchN, c.Pipeline = 2, 0
	for _, i := range []int{0, 5} {
		if _, err := c.Blob(t.Context(), es[i], rest(es[i:])); err != nil {
			t.Fatal(err)
		}
	}
	if st.streams.Load() != 1 || st.batches.Load() < 2 {
		t.Errorf("a service without the stream got %d stream calls and %d batch calls, want 1 and at least 2", st.streams.Load(), st.batches.Load())
	}
}

type treeStore struct {
	store.Store
	trees   map[gitpack.SHA][]*store.Tree
	raw     map[gitpack.SHA][]byte
	once    bool
	reads   atomic.Int64
	commits atomic.Int64
}

func (s *treeStore) Object(_ context.Context, sha gitpack.SHA) (gitpack.Type, []byte, error) {
	if raw, ok := s.raw[sha]; ok {
		return gitpack.Tree, raw, nil
	}
	return 0, nil, errors.New("no object")
}

func (s *treeStore) TreeBulk(_ context.Context, sha gitpack.SHA, _ int) ([]*store.Tree, error) {
	if n := s.reads.Add(1); s.once && n > 1 {
		return nil, errors.New("the tree was read again")
	}
	return s.trees[sha], nil
}

func (s *treeStore) Commit(context.Context, gitpack.SHA) (gitpack.SHA, time.Time, error) {
	s.commits.Add(1)
	return gitpack.SHA{9}, time.Unix(5, 0), nil
}

func treeOf(name string, n int) *store.Tree {
	es := make([]store.Entry, n)
	for i := range es {
		es[i] = store.Entry{Name: fmt.Sprintf("%s%d", name, i), Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, []byte(name+fmt.Sprint(i)))}
	}
	return store.NewTree(gitpack.Hash(gitpack.Tree, store.EncodeTree(es)), es)
}

// TestTheCachesOfARepositoryReadATreeAndACommitOnce: the workspaces of a repository open the same commits again and
// again, and a second one must make no call of the store for a tree or a commit that the first one read.
func TestTheCachesOfARepositoryReadATreeAndACommitOnce(t *testing.T) {
	t.Parallel()
	root, daemon := treeOf("r", 5), t.TempDir()
	st := &treeStore{trees: map[gitpack.SHA][]*store.Tree{root.SHA: {root}}}
	for i, repo := range []string{"a", "a", "b"} {
		c := store.NewCache(st, t.TempDir())
		c.Trees = store.TreesOf(daemon + repo)
		if got, err := c.Tree(t.Context(), root.SHA); err != nil || got != root {
			t.Fatalf("Tree = %v, %v", got, err)
		}
		if tree, when, err := c.Trees.Commit(t.Context(), st, gitpack.SHA{1}); err != nil || tree != (gitpack.SHA{9}) || when.Unix() != 5 {
			t.Fatalf("Commit = %v %v %v", tree, when, err)
		}
		if want := int64(1 + i/2); int64(st.reads.Load()) != want || int64(st.commits.Load()) != want {
			t.Errorf("%d caches of the repositories a and b made %d tree reads and %d commit reads, want %d and %d", i+1, st.reads.Load(), st.commits.Load(), want, want)
		}
	}
}

// TestATreeCacheHoldsAtMostItsEntriesAndKeepsWhatIsInUse: the cache of a daemon that opens many commits must not grow
// without bound, and a tree that a mounted workspace walks must not be dropped.
func TestATreeCacheHoldsAtMostItsEntriesAndKeepsWhatIsInUse(t *testing.T) {
	t.Parallel()
	cache := store.NewTreeCache(100)
	c := store.NewCache(&treeStore{}, t.TempDir())
	c.Trees = cache
	hot := treeOf("hot", 10)
	c.AddTree(hot)
	var last *store.Tree
	for i := range 40 {
		last = treeOf(fmt.Sprint("t", i, "-"), 20)
		c.AddTree(last)
		if c.CachedTree(t.Context(), hot.SHA) == nil {
			t.Fatalf("the tree in use was dropped after %d others", i)
		}
	}
	held := 0
	for i := range 40 {
		if c.CachedTree(t.Context(), treeOf(fmt.Sprint("t", i, "-"), 20).SHA) != nil {
			held++
		}
	}
	if held > 100/21+2 || c.CachedTree(t.Context(), last.SHA) == nil {
		t.Errorf("a tree cache of 100 entries holds %d of 40 trees of 20 entries, and the newest %v", held, c.CachedTree(t.Context(), last.SHA) != nil)
	}
}

// TestATreeReadReturnsTheTreeThatItReadWhateverTheCacheKeeps: a tree cache that is smaller than the response of one bulk
// read must not make the read start again.
func TestATreeReadReturnsTheTreeThatItReadWhateverTheCacheKeeps(t *testing.T) {
	t.Parallel()
	root, a, b := treeOf("r", 2), treeOf("a", 2), treeOf("b", 2)
	st := &treeStore{trees: map[gitpack.SHA][]*store.Tree{root.SHA: {root, a, b}}}
	c := store.NewCache(st, t.TempDir())
	c.Trees = store.NewTreeCache(4)
	if got, err := c.Tree(t.Context(), root.SHA); err != nil || got != root || st.reads.Load() != 1 {
		t.Errorf("Tree = %v, %v after %d reads, want the root after 1", got, err, st.reads.Load())
	}
}

type stallStream struct {
	store.Store
	release chan struct{}
	blobs   map[gitpack.SHA][]byte
}

func (s *stallStream) StreamBlobs(ctx context.Context, shas []gitpack.SHA, fn func(gitpack.SHA, []byte) error) error {
	for i, h := range shas {
		if i == 1 {
			select {
			case <-s.release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if err := fn(h, s.blobs[h]); err != nil {
			return err
		}
	}
	return nil
}

// TestAMissReturnsAtItsOwnBlobWhileTheRestOfItsBatchIsStillRead: the stream stores the first blob of a batch at once, so
// its reader must not wait for the blobs behind it, and Close must end the read of them.
func TestAMissReturnsAtItsOwnBlobWhileTheRestOfItsBatchIsStillRead(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := &stallStream{release: make(chan struct{}), blobs: map[gitpack.SHA][]byte{}}
		var es []store.Entry
		for _, body := range []string{"a", "b", "c"} {
			sha := gitpack.Hash(gitpack.Blob, []byte(body))
			st.blobs[sha] = []byte(body)
			es = append(es, store.Entry{Mode: 0o100644, SHA: sha, Size: 1})
		}
		c := store.NewCache(st, t.TempDir())
		if err := c.UseSegments(); err != nil {
			t.Fatal(err)
		}
		c.Pipeline = 0
		next := func(yield func(store.Entry) bool) {
			_ = yield(es[1]) && yield(es[2])
		}
		returned := make(chan error, 1)
		go func() {
			_, err := c.Blob(t.Context(), es[0], next)
			returned <- err
		}()
		synctest.Wait()
		select {
		case err := <-returned:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("the read of the first blob waited for the rest of its batch")
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestAReaderOfABlobInAStalledBatchReadsItAlone: a batch may be far from a blob that a reader wants now, so the reader
// reads that blob by itself and does not wait for the batch.
func TestAReaderOfABlobInAStalledBatchReadsItAlone(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := &stallStream{release: make(chan struct{}), blobs: map[gitpack.SHA][]byte{}}
		var es []store.Entry
		for _, body := range []string{"a", "b", "c"} {
			sha := gitpack.Hash(gitpack.Blob, []byte(body))
			st.blobs[sha] = []byte(body)
			es = append(es, store.Entry{Mode: 0o100644, SHA: sha, Size: 1})
		}
		c := store.NewCache(st, t.TempDir())
		if err := c.UseSegments(); err != nil {
			t.Fatal(err)
		}
		c.Pipeline = 0
		next := func(yield func(store.Entry) bool) { _ = yield(es[1]) && yield(es[2]) }
		if _, err := c.Blob(t.Context(), es[0], next); err != nil {
			t.Fatal(err)
		}
		returned := make(chan error, 1)
		go func() {
			_, err := c.Blob(t.Context(), es[1], nil)
			returned <- err
		}()
		synctest.Wait()
		select {
		case err := <-returned:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("the read of a blob in a stalled batch waited for the batch")
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestAMissWithNoSlotLeftStillReturnsAtItsOwnBlob: batches that stall in the background must not hold back a later miss,
// which takes the slot of its own, and a third miss with no slot reads its blob alone.
func TestAMissWithNoSlotLeftStillReturnsAtItsOwnBlob(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		st := &stallStream{release: make(chan struct{}), blobs: map[gitpack.SHA][]byte{}}
		c := store.NewCache(st, t.TempDir())
		if err := c.UseSegments(); err != nil {
			t.Fatal(err)
		}
		c.Pipeline = 0
		for _, g := range []string{"a", "b", "c"} {
			var es []store.Entry
			for _, n := range []string{"0", "1", "2"} {
				sha := gitpack.Hash(gitpack.Blob, []byte(g+n))
				st.blobs[sha] = []byte(g + n)
				es = append(es, store.Entry{Mode: 0o100644, SHA: sha, Size: 2})
			}
			returned := make(chan error, 1)
			go func() {
				_, err := c.Blob(t.Context(), es[0], func(yield func(store.Entry) bool) { _ = yield(es[1]) && yield(es[2]) })
				returned <- err
			}()
			synctest.Wait()
			select {
			case err := <-returned:
				if err != nil {
					t.Fatal(err)
				}
			default:
				t.Fatalf("the read of the blob of miss %s waited for its batch", g)
			}
		}
		if own, lone := c.OwnSlotUses.Load(), c.LoneReads.Load(); own != 1 || lone != 1 {
			t.Errorf("own slot uses %d and lone reads %d, want 1 and 1", own, lone)
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestABulkAnswerThatIsWrongIsRefusedAndKeepsNoTree(t *testing.T) {
	t.Parallel()
	sub := treeOf("s", 2)
	rootEntries := []store.Entry{{Name: "d", Mode: 0o40000, SHA: sub.SHA}}
	root := store.NewTree(gitpack.Hash(gitpack.Tree, store.EncodeTree(rootEntries)), rootEntries)
	lie := store.NewTree(sub.SHA, treeOf("other", 2).Entries)
	other := treeOf("x", 1)
	for name, answer := range map[string][]*store.Tree{
		"a subtree that does not hash to its name": {root, lie},
		"a root that does not hash to its name":    {store.NewTree(root.SHA, treeOf("other", 1).Entries), sub},
		"no tree":                                  nil,
		"trees of another root":                    {other, root, sub},
	} {
		for _, via := range []string{"tree", "prefetch"} {
			t.Run(name+" through "+via, func(t *testing.T) {
				t.Parallel()
				st := &treeStore{trees: map[gitpack.SHA][]*store.Tree{root.SHA: answer}, once: true}
				c := store.NewCache(st, t.TempDir())
				var err error
				if via == "tree" {
					_, err = c.Tree(t.Context(), root.SHA)
				} else {
					_, err = c.PrefetchTrees(t.Context(), root.SHA, 100)
				}
				if err == nil || strings.Contains(err.Error(), "read again") {
					t.Errorf("error = %v, want the answer refused at its first read", err)
				}
				for _, tr := range []*store.Tree{root, sub, other} {
					if c.CachedTree(t.Context(), tr.SHA) != nil {
						t.Error("a tree of a refused answer is in the cache")
					}
				}
			})
		}
	}
	st := &treeStore{trees: map[gitpack.SHA][]*store.Tree{root.SHA: {root, sub}}}
	c := store.NewCache(st, t.TempDir())
	if got, err := c.Tree(t.Context(), root.SHA); err != nil || got != root || c.CachedTree(t.Context(), sub.SHA) != sub {
		t.Errorf("Tree after the right answer = %v, %v; want the root and the subtree cached", got, err)
	}
}

func TestABulkTreeOfStoredBytesThatAreNotCanonicalIsAcceptedWhenTheObjectMatches(t *testing.T) {
	t.Parallel()
	blob := gitpack.Hash(gitpack.Blob, []byte("b"))
	sub := gitpack.Hash(gitpack.Tree, nil)
	var raw []byte
	for _, e := range []struct {
		mode, name string
		sha        gitpack.SHA
	}{{"100644", "z", blob}, {"040000", "a", sub}} {
		raw = append(raw, e.mode+" "+e.name+"\x00"...)
		raw = append(raw, e.sha[:]...)
	}
	name := gitpack.Hash(gitpack.Tree, raw)
	got := store.NewTree(name, []store.Entry{{Name: "a", Mode: 0o40000, SHA: sub}, {Name: "z", Mode: 0o100644, SHA: blob}})
	st := &treeStore{trees: map[gitpack.SHA][]*store.Tree{name: {got}}, raw: map[gitpack.SHA][]byte{name: raw}}
	c := store.NewCache(st, t.TempDir())
	if tr, err := c.Tree(t.Context(), name); err != nil || tr != got {
		t.Fatalf("Tree = %v, %v; want the stored tree that has an unsorted order and a padded mode", tr, err)
	}
	wrongRaw := bytes.Replace(raw, []byte("100644 z"), []byte("0100644 z"), 1)
	if bytes.Equal(wrongRaw, raw) {
		t.Fatal("the fixture did not change")
	}
	st = &treeStore{trees: st.trees, raw: map[gitpack.SHA][]byte{name: wrongRaw}, once: true}
	c = store.NewCache(st, t.TempDir())
	if _, err := c.Tree(t.Context(), name); err == nil || c.CachedTree(t.Context(), name) != nil {
		t.Errorf("a tree was accepted whose object bytes do not hash to its name: %v", err)
	}
	other := store.NewTree(name, []store.Entry{{Name: "a", Mode: 0o40000, SHA: sub}, {Name: "y", Mode: 0o100644, SHA: blob}})
	st = &treeStore{trees: map[gitpack.SHA][]*store.Tree{name: {other}}, raw: map[gitpack.SHA][]byte{name: raw}}
	if _, err := store.NewCache(st, t.TempDir()).Tree(t.Context(), name); err == nil {
		t.Error("a tree of other entries was accepted because its object exists")
	}
}

type boundedBlobs struct {
	store.Store
	data    map[gitpack.SHA][]byte
	refused atomic.Int32
	largest atomic.Int64
}

func (b *boundedBlobs) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	var total int64
	out := make([][]byte, len(shas))
	for i, s := range shas {
		out[i] = b.data[s]
		total += int64(len(out[i]))
	}
	if total > 16<<20 {
		b.refused.Add(1)
		return nil, errors.New("413 batch over the bound")
	}
	for {
		old := b.largest.Load()
		if total <= old || b.largest.CompareAndSwap(old, total) {
			break
		}
	}
	return out, nil
}

func TestAReadAheadBatchStaysUnderTheBlobBatchBoundOfTheServer(t *testing.T) {
	t.Parallel()
	b := &boundedBlobs{data: map[gitpack.SHA][]byte{}}
	blob := func(n, tag int) store.Entry {
		d := bytes.Repeat([]byte{byte(tag)}, n)
		sha := gitpack.Hash(gitpack.Blob, d)
		b.data[sha] = d
		return store.Entry{SHA: sha, Size: int64(n)}
	}
	want := blob(10<<20, 1)
	var ahead []store.Entry
	for i := range 7 {
		ahead = append(ahead, blob(1<<20, 10+i))
	}
	c := store.NewCache(b, t.TempDir())
	t.Cleanup(func() { _ = c.Close() })
	next := func(yield func(store.Entry) bool) {
		for _, e := range ahead {
			if !yield(e) {
				return
			}
		}
	}
	f, err := c.Open(t.Context(), want, next)
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	if n := b.refused.Load(); n != 0 {
		t.Errorf("the server refused %d batches, want none", n)
	}
	if n := b.largest.Load(); n != 16<<20 {
		t.Errorf("the batch had %d bytes, want the wanted blob and read-ahead that fill the bound of 16 MiB", n)
	}
}

func TestAWantedBlobAtTheBlobBatchBoundTakesNoReadAhead(t *testing.T) {
	t.Parallel()
	b := &boundedBlobs{data: map[gitpack.SHA][]byte{}}
	blob := func(n, tag int) store.Entry {
		d := bytes.Repeat([]byte{byte(tag)}, n)
		sha := gitpack.Hash(gitpack.Blob, d)
		b.data[sha] = d
		return store.Entry{SHA: sha, Size: int64(n)}
	}
	want, ahead := blob(16<<20, 1), blob(1<<20, 2)
	c := store.NewCache(b, t.TempDir())
	t.Cleanup(func() { _ = c.Close() })
	f, err := c.Open(t.Context(), want, func(yield func(store.Entry) bool) { yield(ahead) })
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	if n := b.refused.Load(); n != 0 || b.largest.Load() != 16<<20 {
		t.Errorf("refused %d batches, largest batch %d bytes, want none refused and no more than the wanted blob in bytes", n, b.largest.Load())
	}
}

type noStreamBlobs struct {
	*boundedBlobs
}

func (noStreamBlobs) StreamBlobs(context.Context, []gitpack.SHA, func(gitpack.SHA, []byte) error) error {
	return store.ErrNoBlobStream
}

func TestAReadAheadBatchPlannedForAStreamStaysUnderTheBoundWhenTheServerHasNoStream(t *testing.T) {
	t.Parallel()
	b := noStreamBlobs{&boundedBlobs{data: map[gitpack.SHA][]byte{}}}
	blob := func(n, tag int) store.Entry {
		d := bytes.Repeat([]byte{byte(tag)}, n)
		sha := gitpack.Hash(gitpack.Blob, d)
		b.data[sha] = d
		return store.Entry{SHA: sha, Size: int64(n)}
	}
	want := blob(10<<20, 1)
	var ahead []store.Entry
	for i := range 7 {
		ahead = append(ahead, blob(1<<20, 10+i))
	}
	c := store.NewCache(b, t.TempDir())
	if err := c.UseSegments(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	f, err := c.Open(t.Context(), want, func(yield func(store.Entry) bool) {
		for _, e := range ahead {
			if !yield(e) {
				return
			}
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	f.Close()
	if n := b.refused.Load(); n != 0 {
		t.Errorf("the server refused %d buffered batches after the stream answered ErrNoBlobStream, want none", n)
	}
}
