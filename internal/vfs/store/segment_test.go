package store_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"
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

// TestASegmentRecordThatHoldsAnotherBlobIsNeverServed: the checksum sits beside the bytes, so a record whose bytes and
// checksum were both replaced by another blob of the same length must still fail against the name of the blob.
func TestASegmentRecordThatHoldsAnotherBlobIsNeverServed(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	a, bs := openSegs(t, dir), []store.SegBlob{store.NewSegBlob([]byte("aaaaaaaa")), store.NewSegBlob([]byte("bbbbbbbb"))}
	if _, err := a.Put(bs[:1]); err != nil {
		t.Fatal(err)
	}
	_ = a.Close()
	segs, _ := filepath.Glob(filepath.Join(dir, "*.seg"))
	f, _ := os.OpenFile(segs[0], os.O_RDWR, 0)
	other := append([]byte("bbbbbbbb"), 0, 0, 0, 0)
	binary.BigEndian.PutUint32(other[8:], crc32.Checksum([]byte("bbbbbbbb"), crc32.MakeTable(crc32.Castagnoli)))
	if _, err := f.WriteAt(other, 8+24); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if _, ok := readSeg(t, openSegs(t, dir), bs[0]); ok {
		t.Error("a record that holds another blob was served")
	}
}

// TestEvictionWorksOnACacheDirectoryThatNoWorkspaceHasMounted: the plugin evicts after its start and after the last
// unmount, when no cache of the process is open on the directory.
func TestEvictionWorksOnACacheDirectoryThatNoWorkspaceHasMounted(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := openSegs(t, filepath.Join(dir, "seg"))
	if _, err := s.Put(segBlobs(2)); err != nil {
		t.Fatal(err)
	}
	if err := s.Seal(); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	store.EvictTo(-1, dir)
	if m, _ := filepath.Glob(filepath.Join(dir, "seg", "*")); len(m) != 0 {
		t.Errorf("%d files of a sealed segment stay after EvictTo with no open cache", len(m))
	}
}

// TestTwoNamesAtOneOffsetNeverServeTheWrongBlob: a sidecar that gives two names the same record must not let the first
// open vouch for the second.
func TestTwoNamesAtOneOffsetNeverServeTheWrongBlob(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	a, bs := openSegs(t, dir), segBlobs(2)
	if _, err := a.Put(bs[:1]); err != nil {
		t.Fatal(err)
	}
	if err := a.Seal(); err != nil {
		t.Fatal(err)
	}
	idx, _ := filepath.Glob(filepath.Join(dir, "*.idx"))
	raw, _ := os.ReadFile(idx[0])
	rec := raw[16 : 16+32]
	sha1 := bs[1].SHA()
	alias := append(append([]byte{}, sha1[:]...), rec[20:]...)
	body := append(append([]byte{}, raw[:16]...), rec...)
	body = append(body, alias...)
	if bytes.Compare(rec[:20], alias[:20]) > 0 {
		body = append(append(append([]byte{}, raw[:16]...), alias...), rec...)
	}
	binary.BigEndian.PutUint32(body[8:], 2)
	sum := sha256.Sum256(body)
	_ = os.WriteFile(idx[0], append(body, sum[:]...), 0o644)
	_ = a.Close()
	peer := openSegs(t, dir)
	if _, ok := readSeg(t, peer, bs[0]); !ok {
		t.Skip("the sidecar was refused as a whole")
	}
	if _, ok := readSeg(t, peer, bs[1]); ok {
		t.Error("the name of another blob was served from a record that holds the first")
	}
}

// TestEvictionReadsTheSizeOfTheDirectoryAndRemovesTheOldestFiles: the limit is a limit of the directory, so the
// eviction must measure it and not trust a counter that other writers and removals change.
func TestEvictionReadsTheSizeOfTheDirectoryAndRemovesTheOldestFiles(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	now := time.Now()
	for name, age := range map[string]time.Duration{"newest": 0, "oldest": -2 * time.Hour, "middle": -time.Hour} {
		p := filepath.Join(dir, "ab", name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, make([]byte, 10), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, now.Add(age), now.Add(age)); err != nil {
			t.Fatal(err)
		}
	}
	store.EvictTo(15, dir)
	left, _ := filepath.Glob(filepath.Join(dir, "ab", "*"))
	if len(left) != 1 || filepath.Base(left[0]) != "newest" {
		t.Errorf("after an eviction to 15 bytes of 30, %v are left, want only the newest", left)
	}
}

// TestManySmallSegmentsDoNotKeepManyFilesOpen: a node that makes a segment for each small fetch must not use up the file
// descriptors of the daemon, whether the process wrote the segments or adopted them.
func TestManySmallSegmentsDoNotKeepManyFilesOpen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, bs := openSegs(t, dir), segBlobs(600)
	for _, b := range bs {
		if _, err := w.Put([]store.SegBlob{b}); err != nil {
			t.Fatal(err)
		}
		if err := w.Seal(); err != nil {
			t.Fatal(err)
		}
	}
	if got := w.OpenFiles(); got > 257 {
		t.Errorf("the writer has %d segment files open after 600 seals, want at most 257", got)
	}
	var pinned []store.SegHandle
	for _, b := range bs[:400] {
		h, ok := w.Open(b.SHA())
		if !ok {
			t.Fatal("a blob is missing")
		}
		pinned = append(pinned, h)
	}
	for _, h := range pinned {
		h.Close()
	}
	if got := w.OpenFiles(); got > 257 {
		t.Errorf("the writer has %d segment files open after 400 pinned blobs closed, want at most 257", got)
	}
	held, ok := w.Open(bs[0].SHA())
	if !ok {
		t.Fatal("the first blob is missing")
	}
	for name, s := range map[string]*store.SegStore{"writer": w, "peer": openSegs(t, dir)} {
		for _, b := range bs {
			if _, ok := readSeg(t, s, b); !ok {
				t.Fatalf("%s lost a blob", name)
			}
		}
		if got := s.OpenFiles(); got > 257 {
			t.Errorf("the %s has %d segment files open after 600 reads, want at most 257", name, got)
		}
	}
	buf := make([]byte, held.N)
	if _, err := held.F.ReadAt(buf, held.Off); err != nil || string(buf) != "blob 0 with some body" {
		t.Errorf("a blob that stayed open reads %q %v after the others closed", buf, err)
	}
	held.Close()
}

// TestASegmentThatAPeerEvictedIsForgotten: the peer removed the files, so the store must not keep the mapping and the
// descriptor of a segment that nothing reads any more.
func TestASegmentThatAPeerEvictedIsForgotten(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	w, bs := openSegs(t, dir), segBlobs(2)
	for _, b := range bs {
		_, _ = w.Put([]store.SegBlob{b})
		_ = w.Seal()
	}
	if _, ok := readSeg(t, w, bs[0]); !ok {
		t.Fatal("the blob is missing")
	}
	segs, _ := filepath.Glob(filepath.Join(dir, "*.seg"))
	for _, p := range segs {
		_ = os.Remove(p)
		_ = os.Remove(p[:len(p)-4] + ".idx")
	}
	w.Prune()
	if w.Has(bs[0].SHA()) || w.Has(bs[1].SHA()) || w.OpenFiles() != 0 {
		t.Errorf("the store holds the blobs %v %v and %d files of segments that were removed", w.Has(bs[0].SHA()), w.Has(bs[1].SHA()), w.OpenFiles())
	}
}

// TestClosingTheLastHandleOfTheActiveSegmentWhileItSealsIsRaceFree: a read of the blob that was just fetched ends while
// the idle seal runs, and both touch the segment.
func TestClosingTheLastHandleOfTheActiveSegmentWhileItSealsIsRaceFree(t *testing.T) {
	t.Parallel()
	s, bs := openSegs(t, t.TempDir()), segBlobs(1)
	if _, err := s.Put(bs); err != nil {
		t.Fatal(err)
	}
	h, ok := s.Open(bs[0].SHA())
	if !ok {
		t.Fatal("the blob is missing")
	}
	done := make(chan struct{})
	go func() { defer close(done); h.Close() }()
	if err := s.Seal(); err != nil {
		t.Fatal(err)
	}
	<-done
}

// TestASegmentThatCannotBeOpenedForNowIsKept: a failure to open the file that is not "gone", as a lack of descriptors
// that passes, must not make the store forget a segment that is still on disk.
func TestASegmentThatCannotBeOpenedForNowIsKept(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root opens every file")
	}
	dir := t.TempDir()
	w, bs := openSegs(t, dir), segBlobs(1)
	_, _ = w.Put(bs)
	_ = w.Seal()
	_ = w.Close()
	s := openSegs(t, dir)
	segs, _ := filepath.Glob(filepath.Join(dir, "*.seg"))
	if err := os.Chmod(segs[0], 0); err != nil {
		t.Fatal(err)
	}
	if _, ok := readSeg(t, s, bs[0]); ok {
		t.Fatal("a segment that cannot be opened was read")
	}
	if err := os.Chmod(segs[0], 0o644); err != nil {
		t.Fatal(err)
	}
	if _, ok := readSeg(t, s, bs[0]); !ok {
		t.Error("the store forgot a segment that was on disk")
	}
}
