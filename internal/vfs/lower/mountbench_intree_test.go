//go:build linux && (amd64 || arm64)

package lower

import (
	"path/filepath"
	"testing"
)

const BridgeIntree = "intree"

var mountedBridges = []string{BridgeFS, BridgeRaw, BridgeIntree}

func mountBench(b *testing.B, v *VFS, mnt, bridge string) (func() error, error) {
	if bridge != BridgeIntree {
		return mountFUSEBench(b, v, mnt, bridge)
	}
	v.SetNodeLog(filepath.Join(b.TempDir(), "nodes"))
	in, err := v.MountIntree(b.Context(), mnt, MountOpts{DirectMount: true})
	if err != nil {
		return nil, err
	}
	return in.Unmount, nil
}
