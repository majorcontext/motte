//go:build linux

package stage

import (
	"crypto/rand"
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

func preflightAt(dfd int, path string) error {
	var dir, target unix.Statx_t
	const want = unix.STATX_TYPE | unix.STATX_MNT_ID
	if err := unix.Statx(dfd, "", unix.AT_EMPTY_PATH, want, &dir); err != nil {
		return err
	}
	switch err := unix.Statx(dfd, path[len(ParentOf(path)):], unix.AT_SYMLINK_NOFOLLOW, want, &target); {
	case err == nil:
		if target.Mode&unix.S_IFMT != unix.S_IFSOCK {
			return fmt.Errorf("stage: %s exists and is not a socket, so a rename over it fails or replaces what is not ours", path)
		}
		if differentMount(&dir, &target) {
			return fmt.Errorf("stage: %s is on another mount than its directory, so a rename over it fails", path)
		}
	case err != unix.ENOENT:
		return err
	}
	var salt [8]byte
	if _, err := rand.Read(salt[:]); err != nil {
		return err
	}
	from, to := fmt.Sprintf(".p.%x", salt), fmt.Sprintf(".p.%xr", salt)
	fd, err := unix.Openat(dfd, from, unix.O_CREAT|unix.O_EXCL|unix.O_WRONLY|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return fmt.Errorf("stage: the directory of %s takes no new name: %w", path, err)
	}
	_ = unix.Close(fd)
	if err := unix.Renameat2(dfd, from, dfd, to, unix.RENAME_NOREPLACE); err != nil {
		return errors.Join(fmt.Errorf("stage: a rename without replace in the directory of %s fails: %w", path, err), cleanup(dfd, from))
	}
	return cleanup(dfd, to)
}

func differentMount(dir, target *unix.Statx_t) bool {
	if dir.Mask&target.Mask&unix.STATX_MNT_ID != 0 {
		return dir.Mnt_id != target.Mnt_id
	}
	return dir.Dev_major != target.Dev_major || dir.Dev_minor != target.Dev_minor
}

func cleanup(dfd int, name string) error {
	if err := unix.Unlinkat(dfd, name, 0); err != nil {
		return fmt.Errorf("stage: the probe name %s stays: %w", name, err)
	}
	return nil
}
