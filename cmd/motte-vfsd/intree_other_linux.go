//go:build linux && !amd64 && !arm64

package main

import (
	"context"
	"errors"

	"go.majorcontext.com/motte/internal/vfs/lower"
)

func mountIntree(context.Context, *lower.VFS, string) (func() error, func() error, error) {
	return nil, nil, errors.New("-fuse-intree needs linux on amd64 or arm64")
}

func intreeSupported() error {
	return errors.New("-fuse-intree needs linux on amd64 or arm64")
}
