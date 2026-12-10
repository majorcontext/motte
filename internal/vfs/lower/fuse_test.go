//go:build linux

package lower

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/upperdir"
)

type fuseStore struct {
	bodies
	tree gitpack.SHA
}

func (s fuseStore) Commit(context.Context, gitpack.SHA) (gitpack.SHA, time.Time, error) {
	return s.tree, time.Unix(1, 0), nil
}

type fuseFile struct {
	path string
	data []byte
}

func skipOrFail(t *testing.T, why string) {
	t.Helper()
	if os.Getenv("MOTTE_TEST_REQUIRE_FUSE") != "" {
		t.Fatal(why)
	}
	t.Skip(why)
}

// TestAKernelMountServesEveryBlobFromItsSegment mounts the lower layer through the kernel and reads files of many sizes
// in every way that a program reads: a blob in a segment is a slice of a file that holds other blobs, so a read near
// its end must never return the bytes of the next blob. It needs root, /dev/fuse and mount(2); MOTTE_TEST_REQUIRE_FUSE
// makes a missing one fail the test.
func TestAKernelMountServesEveryBlobFromItsSegment(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		skipOrFail(t, "the test needs root")
	}
	r := rand.New(rand.NewPCG(5, 6))
	blobs := map[gitpack.SHA][]byte{}
	c := store.NewCache(nil, t.TempDir())
	var files []fuseFile
	var dirs []store.Entry
	for d := range 6 {
		var es []store.Entry
		for i, n := range []int{0, 1, 2, 7, 100, 4095, 4096, 4097, 8191, 20000, 70000, 262144, 262145, 600000} {
			data := make([]byte, n)
			for j := range data {
				data[j] = byte(r.Uint32())
			}
			data = append(data, fmt.Sprintf("d%d f%d", d, i)...)
			sha := gitpack.Hash(gitpack.Blob, data)
			blobs[sha] = data
			name := fmt.Sprintf("f%02d", i)
			es = append(es, store.Entry{Name: name, Mode: 0o100644, SHA: sha, Size: int64(len(data))})
			files = append(files, fuseFile{filepath.Join(fmt.Sprintf("d%d", d), name), data})
		}
		sha := gitpack.Hash(gitpack.Tree, store.EncodeTree(es))
		putTree(c, store.NewTree(sha, es))
		dirs = append(dirs, store.Entry{Name: fmt.Sprintf("d%d", d), Mode: 0o40000, SHA: sha})
	}
	root := gitpack.Hash(gitpack.Tree, store.EncodeTree(dirs))
	putTree(c, store.NewTree(root, dirs))
	c.Store = fuseStore{bodies: bodies{m: blobs}, tree: root}
	if err := c.UseSegments(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	v, err := New(t.Context(), Config{Store: c.Store, Cache: c, Base: root, UpperFS: upperdir.NewMemFS()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	for _, bridge := range []string{"", BridgeRaw} {
		t.Run("bridge="+bridge, func(t *testing.T) {
			mnt := t.TempDir()
			srv, err := v.MountFUSE(t.Context(), mnt, MountOpts{DirectMount: true, Bridge: bridge})
			if err != nil {
				skipOrFail(t, fmt.Sprintf("the kernel mount failed: %v", err))
			}
			t.Cleanup(func() { _ = srv.Unmount() })
			if err := srv.WaitMount(); err != nil {
				skipOrFail(t, fmt.Sprintf("the kernel mount failed: %v", err))
			}
			var wg sync.WaitGroup
			for w := range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range files {
						f := files[(i+w*5)%len(files)]
						if err := checkFuseFile(filepath.Join(mnt, f.path), f.data); err != nil {
							t.Errorf("%s: %v", f.path, err)
							return
						}
					}
				}()
			}
			wg.Wait()
		})
	}
}

func checkFuseFile(path string, want []byte) error {
	got, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if !bytes.Equal(got, want) {
		return fmt.Errorf("read %d bytes, want %d, and the bytes differ", len(got), len(want))
	}
	fi, err := os.Stat(path)
	if err != nil || fi.Size() != int64(len(want)) {
		return fmt.Errorf("stat = %v %v, want size %d", fi, err, len(want))
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	n := int64(len(want))
	for _, off := range []int64{0, 1, n / 2, n - 1, n, n + 100, 4095, 4096, 131071, 131072} {
		if off < 0 {
			continue
		}
		buf := make([]byte, 5000)
		m, err := f.ReadAt(buf, off)
		var exp []byte
		if off < n {
			exp = want[off:min(n, off+5000)]
		}
		if (err != nil && err != io.EOF) || !bytes.Equal(buf[:m], exp) {
			return fmt.Errorf("ReadAt(5000, %d) = %d bytes, %v, want %d bytes", off, m, err, len(exp))
		}
	}
	if n > 0 {
		if end, err := unix.Seek(int(f.Fd()), 0, unix.SEEK_HOLE); err != nil || end != n {
			return fmt.Errorf("SEEK_HOLE = %d %v, want %d", end, err, n)
		}
		mm, err := syscall.Mmap(int(f.Fd()), 0, int(n), syscall.PROT_READ, syscall.MAP_SHARED)
		if err != nil {
			return err
		}
		same := bytes.Equal(mm, want)
		_ = syscall.Munmap(mm)
		if !same {
			return fmt.Errorf("the mapped bytes differ")
		}
	}
	return nil
}
