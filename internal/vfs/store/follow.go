package store

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/eintr"
)

const followerScratchPrefix = "cache-follower-"

func segIdentity(dir string) (lockID, error) {
	var st syscall.Stat_t
	if err := eintr.Do(func() error { return syscall.Stat(filepath.Join(dir, "seg"), &st) }); err != nil {
		return lockID{}, err
	}
	return lockID{unix.Major(uint64(st.Dev)), unix.Minor(uint64(st.Dev)), uint64(st.Ino)}, nil
}

type lockID struct {
	major, minor uint32
	ino          uint64
}

func parseLockHolders(procLocks string, want lockID) []int {
	var pids []int
	for _, line := range strings.Split(procLocks, "\n") {
		f := strings.Fields(line)
		if len(f) < 6 || f[1] != "FLOCK" || f[3] != "WRITE" {
			continue
		}
		id := strings.Split(f[5], ":")
		if len(id) != 3 {
			continue
		}
		maj, e1 := strconv.ParseUint(id[0], 16, 32)
		mnr, e2 := strconv.ParseUint(id[1], 16, 32)
		ino, e3 := strconv.ParseUint(id[2], 10, 64)
		if e1 != nil || e2 != nil || e3 != nil || (lockID{uint32(maj), uint32(mnr), ino}) != want {
			continue
		}
		if pid, err := strconv.Atoi(f[4]); err == nil {
			pids = append(pids, pid)
		}
	}
	return pids
}

// NewFollowerScratch makes the private directory of a follower of the node cache dir, beside the absolute path of the
// cache and never inside it. A crash leaves the directory behind, and an operator removes it.
func NewFollowerScratch(cacheDir string) (string, error) {
	abs, err := filepath.Abs(cacheDir)
	if err != nil {
		return "", err
	}
	return os.MkdirTemp(filepath.Dir(abs), followerScratchPrefix)
}
