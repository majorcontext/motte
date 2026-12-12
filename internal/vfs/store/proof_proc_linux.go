//go:build linux

package store

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
)

// errnoText is the error number of err without the path of a *PathError, so a log line names the cause and no path.
func errnoText(err error) string {
	var e syscall.Errno
	if errors.As(err, &e) {
		return e.Error()
	}
	return "failed"
}

// checkProcfs ties the procfs at proc to this process and to the pidfd: it must be the procfs of the pid namespace of the
// caller (/proc/self names the caller), and the pidfd must name the process pid in it (the Pid line of its fdinfo). A
// kernel whose pidfd fdinfo has no Pid line gives no proof. It returns the reason of a refusal.
func checkProcfs(proc string, pid, pidfd int) string {
	self, err := os.Readlink(filepath.Join(proc, "self"))
	if err != nil {
		return fmt.Sprintf("procfs: the link self is unreadable: %s", errnoText(err))
	}
	if self != strconv.Itoa(os.Getpid()) {
		return "procfs of another pid namespace"
	}
	b, err := os.ReadFile(filepath.Join(proc, "self", "fdinfo", strconv.Itoa(pidfd)))
	if err != nil {
		return fmt.Sprintf("procfs: the fdinfo of the pidfd is unreadable: %s", errnoText(err))
	}
	for _, line := range strings.Split(string(b), "\n") {
		if rest, ok := strings.CutPrefix(line, "Pid:"); ok {
			if n, err := strconv.Atoi(strings.TrimSpace(rest)); err != nil || n != pid {
				return fmt.Sprintf("the pidfd names the process %q in this procfs, not %d", strings.TrimSpace(rest), pid)
			}
			return ""
		}
	}
	return "the kernel shows no Pid in the fdinfo of a pidfd"
}

// holdsLock reports whether the process pid holds the exclusive flock of dir/seg. The descriptors of that process say so
// without a scan of the system-wide lock table, which can skip a row while other locks change. The table answers only
// when those descriptors cannot be read: a permission error, or a process that this procfs hides (hidepid). The reason
// names the source that refused.
func holdsLock(proc, dir string, pid, pidfd int) (bool, string) {
	if why := checkProcfs(proc, pid, pidfd); why != "" {
		return false, why
	}
	id, err := segIdentity(dir)
	if err != nil {
		return false, fmt.Sprintf("stat of the node cache lock file failed: %s", errnoText(err))
	}
	where := fmt.Sprintf("device %d:%d inode %d", id.major, id.minor, id.ino)
	held, derr := descriptorsHold(proc, pid, id)
	switch {
	case derr == nil && held:
		return true, ""
	case derr == nil:
		return false, fmt.Sprintf("the descriptors of process %d show no exclusive flock of it on %s", pid, where)
	case !errors.Is(derr, fs.ErrPermission) && !errors.Is(derr, fs.ErrNotExist):
		return false, fmt.Sprintf("the descriptors of process %d are unreadable: %s", pid, errnoText(derr))
	}
	b, terr := os.ReadFile(filepath.Join(proc, "locks"))
	if terr != nil {
		return false, fmt.Sprintf("the descriptors of process %d are hidden or not readable (%s) and the lock table is unreadable (%s)", pid, errnoText(derr), errnoText(terr))
	}
	holders := parseLockHolders(string(b), id)
	if !slices.Contains(holders, pid) {
		return false, fmt.Sprintf("the descriptors of process %d are hidden or not readable (%s), and the lock table lists the holders %v of the lock on %s", pid, errnoText(derr), holders, where)
	}
	return true, ""
}

// descriptorsHold reports whether a descriptor of the process pid shows an exclusive flock of pid on id. It reads the
// fdinfo of each descriptor and stats no descriptor: stat follows the link to the file behind it, which can be a request
// to a stalled or aborted FUSE mount, while fdinfo is procfs metadata. It stops at the first descriptor that proves it. A
// descriptor that closed meanwhile is skipped. An error that wraps fs.ErrPermission or fs.ErrNotExist for the whole
// descriptor directory means that the process is not readable or is hidden.
func descriptorsHold(proc string, pid int, id lockID) (bool, error) {
	d, err := os.Open(filepath.Join(proc, strconv.Itoa(pid), "fd"))
	if err != nil {
		return false, err
	}
	defer d.Close()
	names, err := d.Readdirnames(-1)
	if err != nil {
		return false, err
	}
	for _, name := range names {
		b, err := os.ReadFile(filepath.Join(proc, strconv.Itoa(pid), "fdinfo", name))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return false, err
		}
		for _, line := range strings.Split(string(b), "\n") {
			if rest, ok := strings.CutPrefix(line, "lock:"); ok && slices.Contains(parseLockHolders(rest, id), pid) {
				return true, nil
			}
		}
	}
	return false, nil
}
