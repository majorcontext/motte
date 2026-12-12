//go:build linux && !(amd64 || arm64)

package fuseoverlay

import (
	"context"
	"errors"
)

type intreeMount interface{ Unmount() error }

func (*fuseLower) mountIntree(context.Context, string) error {
	return errors.New("the in-tree FUSE server needs linux amd64 or arm64")
}
