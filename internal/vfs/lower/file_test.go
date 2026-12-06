//go:build linux

package lower

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
)

type bodies struct {
	store.Store
	m map[gitpack.SHA][]byte
}

func (s bodies) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	out := make([][]byte, len(shas))
	for i, h := range shas {
		out[i] = s.m[h]
	}
	return out, nil
}

// TestAHandleOfABlobInASegmentStopsAtTheEndOfTheBlob: the blob is a slice of a file that holds other blobs, so a read
// or a seek past its end must never reach the bytes of the next blob.
func TestAHandleOfABlobInASegmentStopsAtTheEndOfTheBlob(t *testing.T) {
	t.Parallel()
	v, _ := overlayFixture(t)
	first, second := blobEntry("a", "first blob"), blobEntry("b", "second")
	c := store.NewCache(bodies{m: map[gitpack.SHA][]byte{first.SHA: []byte("first blob"), second.SHA: []byte("second")}}, t.TempDir())
	if err := c.UseSegments(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	bf, err := c.Open(t.Context(), first, func(yield func(store.Entry) bool) { yield(second) })
	if err != nil {
		t.Fatal(err)
	}
	h := &fhandle{v: v, f: bf}
	defer h.Release(t.Context())
	buf := make([]byte, 64)
	res, errno := h.Read(t.Context(), buf, 6)
	if got, _ := res.Bytes(buf); errno != 0 || string(got) != "blob" {
		t.Errorf("Read at 6 = %q %v, want %q", got, errno, "blob")
	}
	if res, _ := h.Read(t.Context(), buf, 10); res.Size() != 0 {
		t.Errorf("Read at the end of the blob has %d bytes", res.Size())
	}
	if off, errno := h.Lseek(t.Context(), 3, unix.SEEK_HOLE); off != 10 || errno != 0 {
		t.Errorf("SEEK_HOLE from 3 = %d %v, want 10", off, errno)
	}
	if _, errno := h.Lseek(t.Context(), 10, unix.SEEK_DATA); errno != syscall.ENXIO {
		t.Errorf("SEEK_DATA at the end = %v, want ENXIO", errno)
	}
}

// TestAHandleWhoseFileIsShorterThanItsBlobAnswersEIO: a read that returns fewer bytes than the blob has, with no
// error, reads as the end of the file to the kernel, so the file looks cut at that byte.
func TestAHandleWhoseFileIsShorterThanItsBlobAnswersEIO(t *testing.T) {
	t.Parallel()
	v, _ := overlayFixture(t)
	f, err := os.Create(filepath.Join(t.TempDir(), "blob"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	if _, err := f.WriteString("0123456789"); err != nil {
		t.Fatal(err)
	}
	h := &fhandle{v: v, f: store.BlobFile{F: f, N: 100}}
	buf := make([]byte, 50)
	if res, errno := h.Read(t.Context(), buf, 0); errno != syscall.EIO {
		t.Errorf("Read of a cut file = %d bytes, %v; want EIO", readSize(res), errno)
	}
}

// TestABaseFileWhoseFileIsShorterThanItsBlobFailsTheRead: end of file inside a blob must fail, so the merged layer
// cannot return a short success.
func TestABaseFileWhoseFileIsShorterThanItsBlobFailsTheRead(t *testing.T) {
	t.Parallel()
	f, err := os.Create(filepath.Join(t.TempDir(), "blob"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	if _, err := f.WriteString("0123456789"); err != nil {
		t.Fatal(err)
	}
	b := &BaseFile{f: store.BlobFile{F: f, N: 100}, size: 100}
	if _, err := b.ReadAt(make([]byte, 50), 0); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("ReadAt of a cut file = %v, want io.ErrUnexpectedEOF", err)
	}
}
