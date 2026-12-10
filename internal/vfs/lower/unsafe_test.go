//go:build linux

package lower

import "unsafe"

func bytesPtr(b []byte) unsafe.Pointer { return unsafe.Pointer(&b[0]) }
