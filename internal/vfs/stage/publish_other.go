//go:build !linux

package stage

import "golang.org/x/sys/unix"

func publishLock(int) (int, error) { return -1, unix.ENOTSUP }
