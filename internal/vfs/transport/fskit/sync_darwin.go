package fskit

import "syscall"

func syncFS() error { return syscall.Sync() }
