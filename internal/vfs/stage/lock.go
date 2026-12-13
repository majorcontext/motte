package stage

import (
	"fmt"
	"os"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/eintr"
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
	return eintr.Value(func() (int, error) { return unix.Open(dir, oPath|unix.O_DIRECTORY|unix.O_CLOEXEC, 0) })
}

// openLock opens the guard lock file of the directory, which is permanent: nothing removes it. It needs search
// permission on the directory and no read permission. A guard that does not exist is made as an unpublished inode,
// given its mode through the descriptor, and linked under its name only when it is complete, so no other process ever
// sees a guard that is not private, and a process that dies before the link leaves nothing. A link that finds the name
// taken means another process won, and this one opens the guard of the winner. The file must be a regular file of the
// user of the process, with one link and no bit for the group or others, or a principal that cannot write the
// directory could hold the lock.
func openLock(dfd int, dir string) (int, error) {
	for range 3 {
		fd, err := unix.Openat(dfd, lockName, unix.O_RDWR|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err == unix.ENOENT {
			if fd, err = publishLock(dfd); err == unix.EEXIST {
				continue
			}
			if err != nil {
				return -1, fmt.Errorf("stage: cannot make the guard of %s: %w", dir, err)
			}
		} else if err != nil {
			return -1, err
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
	return -1, fmt.Errorf("stage: the guard of %s kept changing while it was opened", dir)
}

// lockShared takes the shared guard lock of the directory, which a stager holds from before its bind until its listen
// returns. It never waits on the lock: a sweep holds it only across its entry operations, so the retries have a total
// budget, and a stager that cannot take the lock in time fails with an error. A file system that cannot lock a file
// cannot be swept either, so the stager goes on with a warning.
func lockShared(dfd int, dir string, o Options) (func(), error) {
	fd, err := openLock(dfd, dir)
	if err != nil {
		return nil, err
	}
	release := func() { _ = unix.Close(fd) }
	budget := time.NewTimer(lockBudget)
	defer budget.Stop()
	for {
		switch err := eintr.Do(func() error { return unix.Flock(fd, unix.LOCK_SH|unix.LOCK_NB) }); err {
		case nil:
			return release, nil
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
