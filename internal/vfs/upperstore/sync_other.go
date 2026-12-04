//go:build !darwin

package upperstore

import "os"

func fullSync(f *os.File) error { return f.Sync() }
