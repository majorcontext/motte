//go:build linux

package nodeid

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/eintr"
)

var fallocate = unix.Fallocate

// reserve makes the file n bytes long with its storage allocated, so a write through a mapping cannot fail for lack of
// space after the call succeeds.
func reserve(f *os.File, n int64) error {
	err := eintr.Do(func() error { return fallocate(int(f.Fd()), 0, 0, n) })
	if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOSYS) {
		return reserveByWrite(f, n)
	}
	return err
}
