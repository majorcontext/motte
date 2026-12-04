package store_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
)

func segBlobs(n int) []store.SegBlob {
	out := make([]store.SegBlob, n)
	for i := range out {
		out[i] = store.NewSegBlob([]byte(fmt.Sprintf("blob %d with some body", i)))
	}
	return out
}

func readSeg(t *testing.T, s *store.SegStore, b store.SegBlob) (string, bool) {
	t.Helper()
	h, ok := s.Open(b.SHA())
	if !ok {
		return "", false
	}
	defer h.Close()
	buf := make([]byte, h.N)
	if _, err := h.F.ReadAt(buf, h.Off); err != nil {
		t.Fatal(err)
	}
	return string(buf), true
}

func openSegs(t *testing.T, dir string) *store.SegStore {
	t.Helper()
	s, err := store.OpenSegStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// TestSegmentsServeWhatWasPutToTheNextProcess: a node cache that loses a blob, or serves other bytes for it, fails
// every workspace of the node, so a sealed segment must give its blobs to a process that starts later and to a peer.
func TestSegmentsServeWhatWasPutToTheNextProcess(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	a, bs := openSegs(t, dir), segBlobs(50)
	if _, err := a.Put(bs); err != nil {
		t.Fatal(err)
	}
	peer := openSegs(t, dir)
	if _, ok := readSeg(t, peer, bs[3]); ok {
		t.Fatal("a peer read a blob of a segment that is not sealed")
	}
	if err := a.Seal(); err != nil {
		t.Fatal(err)
	}
	peer.Refresh()
	for i, b := range bs {
		for name, s := range map[string]*store.SegStore{"writer": a, "peer": peer} {
			if got, ok := readSeg(t, s, b); !ok || got != fmt.Sprintf("blob %d with some body", i) {
				t.Fatalf("%s read blob %d = %q %v", name, i, got, ok)
			}
		}
	}
	_ = a.Close()
	if _, ok := readSeg(t, openSegs(t, dir), bs[49]); !ok {
		t.Error("a process that started after the writer exited lacks the blob")
	}
}

// TestASegmentThatLostItsWriterKeepsItsWholeRecords: a writer that dies mid-append leaves a torn last record, and a
// record whose bytes differ from its name must never be served.
func TestASegmentThatLostItsWriterKeepsItsWholeRecords(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	a, bs := openSegs(t, dir), segBlobs(10)
	if _, err := a.Put(bs); err != nil {
		t.Fatal(err)
	}
	a.Abandon()
	segs, _ := filepath.Glob(filepath.Join(dir, "*.seg"))
	fi, _ := os.Stat(segs[0])
	if err := os.Truncate(segs[0], fi.Size()-6); err != nil {
		t.Fatal(err)
	}
	b := openSegs(t, dir)
	b.Refresh()
	for i, bl := range bs {
		if _, ok := readSeg(t, b, bl); ok != (i < 9) {
			t.Errorf("blob %d served = %v after a torn last record", i, ok)
		}
	}
}

// TestASegmentRecordWhoseBytesChangedIsDroppedAtItsFirstOpen: a bad disk or a stray write after the segment was sealed
// must lead to a fetch, not to wrong file content.
func TestASegmentRecordWhoseBytesChangedIsDroppedAtItsFirstOpen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	a, bs := openSegs(t, dir), segBlobs(5)
	if _, err := a.Put(bs); err != nil {
		t.Fatal(err)
	}
	_ = a.Close()
	segs, _ := filepath.Glob(filepath.Join(dir, "*.seg"))
	f, _ := os.OpenFile(segs[0], os.O_RDWR, 0)
	if _, err := f.WriteAt([]byte("X"), 8+24+2); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	b := openSegs(t, dir)
	if _, ok := readSeg(t, b, bs[0]); ok || b.Has(bs[0].SHA()) {
		t.Error("a changed record was served")
	}
	if got, ok := readSeg(t, b, bs[1]); !ok || got != "blob 1 with some body" {
		t.Errorf("the next record = %q %v", got, ok)
	}
}

// TestASegmentWithACorruptIndexIsReadAgainFromItsBytes: the sidecar index is a cache of the segment, so a bad index
// must cost a scan and no blob.
func TestASegmentWithACorruptIndexIsReadAgainFromItsBytes(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	a, bs := openSegs(t, dir), segBlobs(5)
	if _, err := a.Put(bs); err != nil {
		t.Fatal(err)
	}
	_ = a.Close()
	idx, _ := filepath.Glob(filepath.Join(dir, "*.idx"))
	if err := os.WriteFile(idx[0], []byte("garbage"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, ok := readSeg(t, openSegs(t, dir), bs[4]); !ok {
		t.Error("the blob is lost with its index")
	}
}

type countBlobs struct {
	store.Store
	blobs map[gitpack.SHA][]byte
	calls atomic.Int64
}

func (s *countBlobs) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	s.calls.Add(1)
	out := make([][]byte, len(shas))
	for i, h := range shas {
		out[i] = s.blobs[h]
	}
	return out, nil
}

// TestACacheWithSegmentsFetchesABlobOnceAndSurvivesAChangedRecord: the segment is a second form of the node cache, so
// a path caller and an open caller must see the same bytes, a warm blob must cost no store call, and a record that
// changed on disk must be fetched again and not served.
func TestACacheWithSegmentsFetchesABlobOnceAndSurvivesAChangedRecord(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	b := store.NewSegBlob([]byte("small blob body"))
	st := &countBlobs{blobs: map[gitpack.SHA][]byte{b.SHA(): []byte("small blob body")}}
	c := store.NewCache(st, dir)
	if err := c.UseSegments(); err != nil {
		t.Fatal(err)
	}
	e := store.Entry{SHA: b.SHA(), Size: int64(len("small blob body"))}
	f, err := c.Open(t.Context(), e, nil)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, f.N)
	_, _ = f.F.ReadAt(got, f.Off)
	f.Close()
	p, err := c.Blob(t.Context(), e, nil)
	if body, _ := os.ReadFile(p); err != nil || string(got) != "small blob body" || string(body) != "small blob body" || st.calls.Load() != 1 {
		t.Fatalf("Open = %q, Blob file = %q %v after %d store calls, want the body twice and 1 call", got, body, err, st.calls.Load())
	}
	_ = c.Close()
	_ = os.Remove(p)
	segs, _ := filepath.Glob(filepath.Join(dir, "seg", "*.seg"))
	sf, _ := os.OpenFile(segs[0], os.O_RDWR, 0)
	_, _ = sf.WriteAt([]byte("X"), 8+24+1)
	_ = sf.Close()
	c = store.NewCache(st, dir)
	t.Cleanup(func() { _ = c.Close() })
	if err := c.UseSegments(); err != nil {
		t.Fatal(err)
	}
	f, err = c.Open(t.Context(), e, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	_, _ = f.F.ReadAt(got, f.Off)
	if string(got) != "small blob body" || st.calls.Load() != 2 {
		t.Errorf("after a changed record Open = %q with %d store calls, want the fetched body and 2", got, st.calls.Load())
	}
}

// TestAHandleThatWasOpenBeforeCloseStaysReadable: a FUSE read may still use a blob when the daemon closes its cache, so
// the segment must close with its last handle and not before.
func TestAHandleThatWasOpenBeforeCloseStaysReadable(t *testing.T) {
	t.Parallel()
	a, bs := openSegs(t, t.TempDir()), segBlobs(3)
	if _, err := a.Put(bs); err != nil {
		t.Fatal(err)
	}
	h, ok := a.Open(bs[1].SHA())
	if !ok {
		t.Fatal("the blob is missing")
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, h.N)
	if _, err := h.F.ReadAt(buf, h.Off); err != nil || string(buf) != "blob 1 with some body" {
		t.Errorf("read after Close = %q %v", buf, err)
	}
	h.Close()
}

// TestACacheFileOfASmallBlobWorksWithSegments: File is the path API of the cache, and a store without a stream gets a
// small blob through the segment, so File must still give the file.
func TestACacheFileOfASmallBlobWorksWithSegments(t *testing.T) {
	t.Parallel()
	b := store.NewSegBlob([]byte("small blob body"))
	c := store.NewCache(&countBlobs{blobs: map[gitpack.SHA][]byte{b.SHA(): []byte("small blob body")}}, t.TempDir())
	t.Cleanup(func() { _ = c.Close() })
	if err := c.UseSegments(); err != nil {
		t.Fatal(err)
	}
	f, err := c.File(t.Context(), b.SHA())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if body, _ := io.ReadAll(f); string(body) != "small blob body" {
		t.Errorf("File = %q", body)
	}
}

// TestCachesOfOneProcessShareTheirSegmentsAndAnIdleSegmentIsSealed: the workspaces of a node run in one process with a
// cache each, so a blob that one fetched must cost the others no fetch, and a segment that stays idle must be sealed so
// that other processes can read it.
func TestCachesOfOneProcessShareTheirSegmentsAndAnIdleSegmentIsSealed(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	b := store.NewSegBlob([]byte("shared body"))
	st := &countBlobs{blobs: map[gitpack.SHA][]byte{b.SHA(): []byte("shared body")}}
	e := store.Entry{SHA: b.SHA(), Size: int64(len("shared body"))}
	var caches [2]*store.Cache
	for i := range caches {
		caches[i] = store.NewCache(st, dir)
		if err := caches[i].UseSegments(); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range caches {
		f, err := c.Open(t.Context(), e, nil)
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
	}
	if st.calls.Load() != 1 {
		t.Errorf("two caches made %d store calls for one blob, want 1", st.calls.Load())
	}
	if idx, _ := filepath.Glob(filepath.Join(dir, "seg", "*.idx")); len(idx) != 0 {
		t.Fatal("a segment was sealed while it was in use")
	}
	store.SealIdle(time.Now().Add(time.Hour), time.Minute)
	if idx, _ := filepath.Glob(filepath.Join(dir, "seg", "*.idx")); len(idx) != 1 {
		t.Errorf("an idle segment was not sealed: %v", idx)
	}
	for _, c := range caches {
		_ = c.Close()
	}
}

// TestEvictingTheOldestSegmentLeavesAnOpenBlobReadableAndDropsTheRest: the node cache has a size budget, and a workspace
// that is mounted must keep serving the file that it has open while the segment of that file is removed.
func TestEvictingTheOldestSegmentLeavesAnOpenBlobReadableAndDropsTheRest(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, bs := openSegs(t, dir), segBlobs(3)
	for _, b := range bs {
		if _, err := s.Put([]store.SegBlob{b}); err != nil {
			t.Fatal(err)
		}
		if err := s.Seal(); err != nil {
			t.Fatal(err)
		}
	}
	h, ok := s.Open(bs[0].SHA())
	if !ok {
		t.Fatal("the oldest blob is missing")
	}
	for _, b := range bs[1:] {
		if g, ok := s.Open(b.SHA()); ok {
			g.Close()
		}
	}
	if !s.EvictOldest() {
		t.Fatal("nothing was evicted")
	}
	if s.Has(bs[0].SHA()) || !s.Has(bs[1].SHA()) || !s.Has(bs[2].SHA()) {
		t.Errorf("after the eviction the blobs are held = %v %v %v, want false true true", s.Has(bs[0].SHA()), s.Has(bs[1].SHA()), s.Has(bs[2].SHA()))
	}
	if segs, _ := filepath.Glob(filepath.Join(dir, "*.seg")); len(segs) != 2 {
		t.Errorf("%d segment files after an eviction of one of 3", len(segs))
	}
	buf := make([]byte, h.N)
	if _, err := h.F.ReadAt(buf, h.Off); err != nil || string(buf) != "blob 0 with some body" {
		t.Errorf("the open blob of an evicted segment reads %q %v", buf, err)
	}
	h.Close()
	if _, err := h.F.ReadAt(buf, h.Off); err == nil {
		t.Error("the file of an evicted segment stays open after its last blob closed")
	}
}

// TestEvictingFilesRemovesTheOldestFirst: a node cache over its budget removes what it fetched longest ago.
func TestEvictingFilesRemovesTheOldestFirst(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	now := time.Now()
	for i, name := range []string{"newest", "oldest", "middle"} {
		p := filepath.Join(dir, "ab", name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, make([]byte, 10), 0o644); err != nil {
			t.Fatal(err)
		}
		at := now.Add(time.Duration([]int{0, -2, -1}[i]) * time.Hour)
		if err := os.Chtimes(p, at, at); err != nil {
			t.Fatal(err)
		}
	}
	total := int64(30)
	store.EvictFilesWhile(dir, func() bool {
		defer func() { total -= 10 }()
		return total > 15
	})
	left, _ := filepath.Glob(filepath.Join(dir, "ab", "*"))
	if len(left) != 1 || filepath.Base(left[0]) != "newest" {
		t.Errorf("after the eviction %v are left, want only the newest", left)
	}
}

// TestACacheFetchesABlobAgainAfterItsSegmentWasEvicted: an evicted blob is a miss, not a failure.
func TestACacheFetchesABlobAgainAfterItsSegmentWasEvicted(t *testing.T) {
	t.Parallel()
	b := store.NewSegBlob([]byte("evicted body"))
	st := &countBlobs{blobs: map[gitpack.SHA][]byte{b.SHA(): []byte("evicted body")}}
	c := store.NewCache(st, t.TempDir())
	if err := c.UseSegments(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	e := store.Entry{SHA: b.SHA(), Size: int64(len("evicted body"))}
	for range 2 {
		f, err := c.Open(t.Context(), e, nil)
		if err != nil {
			t.Fatal(err)
		}
		f.Close()
		if err := store.SealCache(c); err != nil {
			t.Fatal(err)
		}
		store.EvictOldestSegment(c)
	}
	if st.calls.Load() != 2 {
		t.Errorf("%d store calls for a blob that was evicted once, want 2", st.calls.Load())
	}
}
