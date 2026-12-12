// Package sockguard serializes the processes that start or stop on one unix socket path.
package sockguard

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

// ErrBusy means that another process holds the guard of the path.
var ErrBusy = errors.New("another process starts or stops on the endpoint; retry")

// ErrNotRegular means that the guard path holds something other than a regular file, which the guard never follows or
// uses.
var ErrNotRegular = errors.New("the guard path is not a regular file")

// Lock takes the guard of a socket path, the lock file path+".lock", which must lie in a directory that no other user
// writes.
func Lock(path string) (*os.File, error) { return LockFile(path + ".lock") }

// LockFile takes the guard that the file lock names, which must lie in a directory that no other user writes. The holders
// keep it for one check, one unlink or one bind, never while they serve. It never waits: a held guard fails, a start
// then leaves the path alone and the supervisor retries, and a shutdown leaves the path to the stale check of the next
// start. It follows no symbolic link and uses only a regular file, so a path that someone replaced with a link, a
// directory or a pipe is refused.
func LockFile(lock string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(lock), 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(lock, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, err
	}
	if fi, err := f.Stat(); err != nil || !fi.Mode().IsRegular() {
		_ = f.Close()
		return nil, errors.Join(ErrNotRegular, err)
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, ErrBusy
		}
		return nil, err
	}
	return f, nil
}
