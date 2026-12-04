package materialize

import (
	"io/fs"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

func init() { syncFS = syncDarwinTree }

// syncDarwinTree flushes every file and directory of the checkout to the drive. macOS has no syncfs, and fsync
// leaves the data in the drive cache, so each entry gets F_FULLFSYNC.
func syncDarwinTree(root string) error {
	return filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type()&fs.ModeSymlink != 0 {
			return nil
		}
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		_, err = unix.FcntlInt(f.Fd(), unix.F_FULLFSYNC, 0)
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		return err
	})
}
