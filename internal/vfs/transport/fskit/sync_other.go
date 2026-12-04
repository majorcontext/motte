//go:build !darwin

package fskit

import "syscall"

func syncFS() error {
	syscall.Sync()
	return nil
}
