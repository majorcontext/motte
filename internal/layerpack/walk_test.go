package layerpack

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"
)

type walkFS struct {
	fstest.MapFS
	reads, stats int
	cancel       context.CancelFunc
	cancelAt     int
}

func (f *walkFS) Lstat(name string) (fs.FileInfo, error) {
	f.stats++
	return f.MapFS.Lstat(name)
}

func (f *walkFS) ReadDir(name string) ([]fs.DirEntry, error) {
	f.reads++
	if f.cancel != nil && f.reads == f.cancelAt {
		f.cancel()
	}
	return f.MapFS.ReadDir(name)
}

func TestPackDirectoryDepth(t *testing.T) {
	t.Parallel()
	for _, depth := range []int{1024, 1025} {
		for _, empty := range []bool{false, true} {
			name := strings.Repeat("d/", depth-1) + "d"
			entry := &fstest.MapFile{Mode: fs.ModeDir | 0o755}
			if !empty {
				name += "/file"
				entry = &fstest.MapFile{Data: []byte("x")}
			}
			var want error
			if depth > 1024 {
				want = ErrTooLarge
			} else if empty {
				want = ErrEmpty
			}
			for _, root := range []string{"d", ".", strings.Repeat("d/", depth-1) + "d"} {
				st := newStore()
				_, err := Pack(t.Context(), fstest.MapFS{name: entry}, st, Options{Roots: []string{root}})
				if !errors.Is(err, want) {
					t.Fatalf("depth %d, empty %t: error = %v, want %v", depth, empty, err, want)
				}
				if want != nil && len(st.objs) != 0 {
					t.Fatal("failed walk stored objects")
				}
			}
		}
	}
}

func TestPackRejectsDeepRootBeforeFileSystemCalls(t *testing.T) {
	t.Parallel()
	f := &walkFS{MapFS: fstest.MapFS{}}
	_, err := Pack(t.Context(), f, newStore(), Options{Roots: []string{strings.Repeat("d/", 1024) + "d"}})
	if !errors.Is(err, ErrTooLarge) || f.stats != 0 || f.reads != 0 {
		t.Fatalf("error = %v, stats = %d, reads = %d; want ErrTooLarge without file system calls", err, f.stats, f.reads)
	}
}

func TestPackCancelsDirectoryWalk(t *testing.T) {
	t.Parallel()
	for _, cancelAt := range []int{0, 1, 2} {
		ctx, cancel := context.WithCancel(t.Context())
		f := &walkFS{MapFS: fstest.MapFS{"d/a": {Mode: fs.ModeDir | 0o755}, "d/b": {Mode: fs.ModeDir | 0o755}}, cancel: cancel, cancelAt: cancelAt}
		if cancelAt == 0 {
			cancel()
		}
		st := newStore()
		_, err := Pack(ctx, f, st, Options{Roots: []string{"d"}})
		cancel()
		if !errors.Is(err, context.Canceled) || f.reads != cancelAt || len(st.objs) != 0 {
			t.Fatalf("error = %v, reads = %d, objects = %d; want cancellation after %d reads without objects", err, f.reads, len(st.objs), cancelAt)
		}
	}
}
