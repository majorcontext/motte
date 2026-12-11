//go:build linux && (amd64 || arm64)

package main

import (
	"context"

	"go.majorcontext.com/motte/internal/vfs/lower"
)

func mountIntree(ctx context.Context, v *lower.VFS, mnt string) (unmount func() error, wait func() error, err error) {
	m, err := v.MountIntree(ctx, mnt, lower.MountOpts{DefaultPermission: true})
	if err != nil {
		return nil, nil, err
	}
	return m.Unmount, m.Wait, nil
}

func intreeSupported() error { return nil }
