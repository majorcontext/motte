package fsbench

import (
	"fmt"
	"syscall"
)

var fsMagic = map[int64]string{
	0xef53: "ext4", 0x01021994: "tmpfs", 0x794c7630: "overlay", 0x65735546: "fuse",
	0x58465342: "xfs", 0x9123683e: "btrfs", 0x6969: "nfs", 0x01021997: "9p",
}

func syncAll() error {
	syscall.Sync()
	return nil
}

func osVersion() string {
	var u syscall.Utsname
	if err := syscall.Uname(&u); err != nil {
		return ""
	}
	rel := make([]byte, 0, len(u.Release))
	for _, c := range u.Release {
		if c == 0 {
			break
		}
		rel = append(rel, byte(c))
	}
	return string(rel)
}

func fsType(dir string) (string, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return "", err
	}
	if name, ok := fsMagic[int64(st.Type)]; ok {
		return name, nil
	}
	return fmt.Sprintf("0x%x", int64(st.Type)), nil
}
