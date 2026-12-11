package stage

import (
	"fmt"
	"os"
	"time"

	"golang.org/x/sys/unix"
)

const lockName = ".stage.lock"

var (
	lockBudget = time.Second
	lockRetry  = 20 * time.Millisecond
)

func openDir(dir string) (int, error) {
	if dir == "" {
		dir = "./"
	}
	for {
		fd, err := unix.Open(dir, oPath|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
		if err != unix.EINTR {
			return fd, err
		}
	}
}

// openLock opens the guard lock file of the directory, which is permanent: nothing removes it. It needs search
// permission on the directory and no read permission. It sets the mode of a file that it created, through the
// descriptor, and never changes the mode of a file that existed. The file must be a regular file of the user of the process, with
// one link and no bit for the group or others, or a principal that cannot write the directory could hold the lock.
func openLock(dfd int) (int, error) {
	created := true
	fd, err := unix.Openat(dfd, lockName, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err == unix.EEXIST {
		created = false
		fd, err = unix.Openat(dfd, lockName, unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	}
	if err != nil {
		return -1, err
	}
	if created {
		if err := unix.Fchmod(fd, 0o600); err != nil {
			_ = unix.Close(fd)
			return -1, err
		}
	}
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		_ = unix.Close(fd)
		return -1, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || int(st.Uid) != os.Getuid() || st.Nlink != 1 || st.Mode&0o077 != 0 || st.Mode&0o600 != 0o600 {
		_ = unix.Close(fd)
		return -1, fmt.Errorf("stage: %s is not a regular file of this user with one link, the owner bits rw and no group or other bits", lockName)
	}
	return fd, nil
}

// lockShared takes the shared guard lock of the directory, which a stager holds from before its bind until its listen
// returns. It never waits on the lock: a sweep holds it only across its entry operations, so the retries have a total
// budget, and a stager that cannot take the lock in time fails with an error. A file system that cannot lock a file
// cannot be swept either, so the stager goes on with a warning.
func lockShared(dfd int, dir string, o Options) (func(), error) {
	fd, err := openLock(dfd)
	if err != nil {
		return nil, err
	}
	release := func() { _ = unix.Close(fd) }
	budget := time.NewTimer(lockBudget)
	defer budget.Stop()
	for {
		switch err := unix.Flock(fd, unix.LOCK_SH|unix.LOCK_NB); err {
		case nil:
			return release, nil
		case unix.EINTR:
		case unix.EWOULDBLOCK:
			retry := time.NewTimer(lockRetry)
			select {
			case <-retry.C:
			case <-budget.C:
				retry.Stop()
				release()
				return nil, fmt.Errorf("stage: the directory %s stayed locked by a sweep for %s", dir, lockBudget)
			}
		case unix.EINVAL, unix.ENOTSUP:
			if o.Warn != nil {
				o.Warn("stage: the file system of %s cannot lock a file, so a sweep cannot guard it: %v", dir, err)
			}
			return release, nil
		default:
			release()
			return nil, err
		}
	}
}
