//go:build linux && (amd64 || arm64)

package lower

import "context"

func init() {
	mountEntries = append(mountEntries, struct {
		name  string
		mount func(*VFS, context.Context, string) error
	}{"MountIntree", func(v *VFS, ctx context.Context, mnt string) error {
		_, err := v.MountIntree(ctx, mnt, MountOpts{})
		return err
	}})
}
