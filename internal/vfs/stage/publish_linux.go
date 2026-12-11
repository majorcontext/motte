package stage

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"

	"golang.org/x/sys/unix"
)

var (
	tmpfile         = unpublishedInode
	renameNoReplace = unix.Renameat2
	linkat          = unix.Linkat
	beforeLink      = func() {}
)

func unpublishedInode(dfd int) (int, error) {
	return unix.Openat(dfd, ".", unix.O_TMPFILE|unix.O_RDWR|unix.O_CLOEXEC, 0o600)
}

// publishLock makes the guard as a private inode and gives it its name without replacing a guard that exists. Any
// failure to make or link an anonymous inode, other than a name that is already taken, sends it to a temporary name
// that no sweep matches, because a file system may refuse O_TMPFILE in a directory that the process cannot read. A
// process that dies before the rename leaves only that name, which an operator may delete.
func publishLock(dfd int) (int, error) {
	if fd, err := tmpfile(dfd); err == nil {
		fd, err = linkLock(dfd, fd)
		if err == nil || err == unix.EEXIST {
			return fd, err
		}
	}
	return renameLock(dfd)
}

func linkLock(dfd, fd int) (int, error) {
	if err := unix.Fchmod(fd, 0o600); err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	beforeLink()
	if err := linkat(unix.AT_FDCWD, "/proc/self/fd/"+strconv.Itoa(fd), dfd, lockName, unix.AT_SYMLINK_FOLLOW); err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	return fd, nil
}

var errNoReplace = errors.New("the file system lacks both O_TMPFILE and RENAME_NOREPLACE")

const tempTries = 8

func renameLock(dfd int) (int, error) {
	var fd int
	var name string
	for range tempTries {
		var suffix [8]byte
		if _, err := rand.Read(suffix[:]); err != nil {
			return -1, err
		}
		name = lockName + "." + hex.EncodeToString(suffix[:])
		var err error
		if fd, err = unix.Openat(dfd, name, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600); err == nil {
			break
		} else if err != unix.EEXIST {
			return -1, err
		}
		fd = -1
	}
	if fd < 0 {
		return -1, fmt.Errorf("no free temporary name for the guard after %d tries", tempTries)
	}
	if err := unix.Fchmod(fd, 0o600); err != nil {
		_ = unix.Close(fd)
		_ = unix.Unlinkat(dfd, name, 0)
		return -1, err
	}
	beforeLink()
	if err := renameNoReplace(dfd, name, dfd, lockName, unix.RENAME_NOREPLACE); err != nil {
		_ = unix.Close(fd)
		_ = unix.Unlinkat(dfd, name, 0)
		if err == unix.ENOSYS || err == unix.EINVAL || err == unix.EOPNOTSUPP {
			return -1, errNoReplace
		}
		return -1, err
	}
	return fd, nil
}
