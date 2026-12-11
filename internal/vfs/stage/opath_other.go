//go:build !linux

package stage

import "golang.org/x/sys/unix"

const oPath = unix.O_RDONLY
