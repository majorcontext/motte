//go:build linux && !(amd64 || arm64)

package lower

import "testing"

var mountedBridges = []string{BridgeFS, BridgeRaw}

func mountBench(b *testing.B, v *VFS, mnt, bridge string) (func() error, error) {
	return mountFUSEBench(b, v, mnt, bridge)
}
