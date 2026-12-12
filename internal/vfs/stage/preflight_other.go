//go:build !linux

package stage

import "golang.org/x/sys/unix"

func preflightAt(int, string) error { return unix.ENOTSUP }
