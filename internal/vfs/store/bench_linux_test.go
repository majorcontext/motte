package store_test

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"golang.org/x/sys/unix"
)

// BenchmarkTmpfile reports whether the file system of the temporary directory opens an unnamed file and links it, and
// the cost of 2000 files made that way and with a temporary file and a rename.
func BenchmarkTmpfile(b *testing.B) {
	dir := b.TempDir()
	probe := func(i int) error {
		f, err := os.OpenFile(dir, unix.O_TMPFILE|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		defer f.Close()
		return unix.Linkat(unix.AT_FDCWD, "/proc/self/fd/"+strconv.Itoa(int(f.Fd())), unix.AT_FDCWD, filepath.Join(dir, "t"+strconv.Itoa(i)), unix.AT_SYMLINK_FOLLOW)
	}
	if err := probe(-1); err != nil {
		b.Skipf("no unnamed files: %v", err)
	}
	for range b.N {
		for i := range 2000 {
			if err := probe(i); err != nil {
				b.Fatal(err)
			}
		}
	}
}
