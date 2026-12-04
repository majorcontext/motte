package fskit

import (
	"golang.org/x/sys/unix"
)

// mountTable is the set of mount points that getfsstat lists.
func mountTable() (map[string]bool, error) {
	n, err := unix.Getfsstat(nil, unix.MNT_NOWAIT)
	if err != nil {
		return nil, err
	}
	buf := make([]unix.Statfs_t, n+8)
	if n, err = unix.Getfsstat(buf, unix.MNT_NOWAIT); err != nil {
		return nil, err
	}
	table := make(map[string]bool, n)
	for _, st := range buf[:n] {
		table[unix.ByteSliceToString(st.Mntonname[:])] = true
	}
	return table, nil
}
