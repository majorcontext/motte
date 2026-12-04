package upperstore

import (
	"os"

	"golang.org/x/sys/unix"
)

// fsync alone leaves the data in the drive cache on macOS.
func fullSync(f *os.File) error {
	_, err := unix.FcntlInt(f.Fd(), unix.F_FULLFSYNC, 0)
	return err
}
