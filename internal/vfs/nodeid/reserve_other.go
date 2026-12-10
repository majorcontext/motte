//go:build !linux

package nodeid

import "os"

func reserve(f *os.File, n int64) error { return reserveByWrite(f, n) }
