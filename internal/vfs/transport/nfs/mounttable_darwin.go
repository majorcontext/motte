package nfs

import (
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

const pcCaseSensitive = 11

// canonDir is the path of dir as the kernel names it, with links resolved and each name in its stored case. fold
// reports a volume that ignores case.
func canonDir(dir string) (path string, fold bool, err error) {
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return "", false, &os.PathError{Op: "open", Path: dir, Err: err}
	}
	defer unix.Close(fd)
	var buf [1024]byte
	if _, _, e := unix.Syscall(unix.SYS_FCNTL, uintptr(fd), unix.F_GETPATH, uintptr(unsafe.Pointer(&buf[0]))); e != 0 {
		return "", false, &os.PathError{Op: "getpath", Path: dir, Err: e}
	}
	sensitive, perr := unix.Fpathconf(fd, pcCaseSensitive)
	return unix.ByteSliceToString(buf[:]), perr == nil && sensitive == 0, nil
}

// mountTable lists the mount points that getfsstat reports, with the file system type and the source of each. It
// never touches a mount point, so it answers while a daemon is down.
func mountTable() (map[string]mountInfo, error) {
	n, err := unix.Getfsstat(nil, unix.MNT_NOWAIT)
	if err != nil {
		return nil, err
	}
	buf := make([]unix.Statfs_t, n+8)
	if n, err = unix.Getfsstat(buf, unix.MNT_NOWAIT); err != nil {
		return nil, err
	}
	table := make(map[string]mountInfo, n)
	for _, st := range buf[:n] {
		table[unix.ByteSliceToString(st.Mntonname[:])] = mountInfo{unix.ByteSliceToString(st.Fstypename[:]), unix.ByteSliceToString(st.Mntfromname[:])}
	}
	return table, nil
}
