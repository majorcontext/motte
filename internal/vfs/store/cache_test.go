package store_test

import (
	"bufio"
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

	"github.com/majorcontext/tools/testcount"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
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
	for name, body := range map[string]string{".tmp-123": "half", "cdef": "blob"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	store.RemoveStrayTemps(filepath.Dir(dir))
	if _, err := os.Stat(filepath.Join(dir, ".tmp-123")); err == nil {
		t.Error("the stray temporary file stays")
	}
	if _, err := os.Stat(filepath.Join(dir, "cdef")); err != nil {
		t.Error(err)
	}
}

func TestRemoveStrayTempsOfAMissingDirectoryIsANoOp(t *testing.T) {
	t.Parallel()
	store.RemoveStrayTemps(filepath.Join(t.TempDir(), "absent"))
}

const writerEnv = "MOTTE_TEST_TMP_WRITER"

const publisherEnv = "MOTTE_TEST_PUBLISHER"

func init() {
	if spec := os.Getenv(publisherEnv); spec != "" {
		c := store.NewCache(nil, spec)
		_ = store.Publish(c, gitpack.Hash(gitpack.Blob, []byte("x")), 8, func(w io.Writer) error {
			_, _ = w.Write([]byte("half"))
			fmt.Println("writing")
			_, _ = io.Copy(io.Discard, os.Stdin)
			return nil
		})
		os.Exit(0)
	}
	if dir := os.Getenv(writerEnv); dir != "" {
		f, err := store.CreateLockedTempForTest(dir)
		if err != nil {
			os.Exit(2)
		}
		fmt.Println(f.Name())
		_, _ = io.Copy(io.Discard, os.Stdin)
		os.Exit(0)
	}
}

// TestRemoveStrayTempsKeepsTheFileOfALiveWriterInAnotherProcess: a sweep that removed the temporary file of a live writer
// in a second process that shares the node cache would make the rename of that writer fail with ENOENT.
func TestRemoveStrayTempsKeepsTheFileOfALiveWriterInAnotherProcess(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cmd := testcount.Command(t, os.Args[0])
	cmd.Env = append(os.Environ(), writerEnv+"="+dir)
	in, _ := cmd.StdinPipe()
	out, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	name, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	name = strings.TrimSpace(name)
	store.RemoveStrayTemps(dir)
	if _, err := os.Stat(name); err != nil {
		t.Fatal("the sweep removed the file of a live writer")
	}
	_ = in.Close()
	_ = cmd.Wait()
	store.RemoveStrayTemps(dir)
	if _, err := os.Stat(name); err == nil {
		t.Error("the sweep kept the file of a writer that exited")
	}
}

// TestACrashMidWriteLeavesNothingUnderTheNameOfABlob: a half file under the name of a blob would be served
// to every workspace of the node, so the name must appear only when the whole blob is on disk.
func TestACrashMidWriteLeavesNothingUnderTheNameOfABlob(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c := store.NewCache(nil, dir)
	sha := gitpack.Hash(gitpack.Blob, []byte("x"))
	cmd := testcount.Command(t, os.Args[0])
	cmd.Env = append(os.Environ(), publisherEnv+"="+dir)
	out, _ := cmd.StdoutPipe()
	in, _ := cmd.StdinPipe()
	defer in.Close()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if _, err := bufio.NewReader(out).ReadString('\n'); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	if c.HasBlob(sha) {
		t.Fatal("a writer that was killed mid-write left a file under the name of the blob")
	}
	store.RemoveStrayTemps(dir)
	if err := store.Publish(c, sha, 1, func(w io.Writer) error { _, err := w.Write([]byte("x")); return err }); err != nil || !c.HasBlob(sha) {
		t.Errorf("Publish after the crash = %v, HasBlob %v", err, c.HasBlob(sha))
	}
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
	c.PrefetchN, c.Pipeline = 10, 2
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
}

func (s *fakeStream) StreamBlobs(_ context.Context, shas []gitpack.SHA, fn func(gitpack.SHA, []byte) error) error {
	s.streams.Add(1)
	for i, h := range shas {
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
	st := &fakeStream{failAt: 3, failErr: errors.New("connection reset")}
	c, es := mk(st)
	if _, err := c.Blob(t.Context(), es[0], rest(es)); err != nil {
		t.Fatalf("a stream that fails after 3 blobs failed the read of the first: %v", err)
	}
	for i, e := range es {
		if c.HasBlob(e.SHA) != (i < 3) {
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
