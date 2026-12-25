//go:build linux && !(amd64 || arm64)

package fuseoverlay

import (
	"context"
	"errors"
	"time"
)

type intreeMount interface {
	UnmountUnused(by time.Time) error
	Wait() error
}

func (*fuseLower) mountIntree(context.Context, string) error {
	return errors.New("the in-tree FUSE server needs linux amd64 or arm64")
}

func (*fuseLower) canExport() error {
	return refuse("the in-tree FUSE server needs linux amd64 or arm64")
}

func (*fuseLower) export(context.Context) (lowerExport, error) {
	return nil, refuse("the in-tree FUSE server needs linux amd64 or arm64")
}

func (*fuseLower) adopt(context.Context, Lower) (heldLower, error) {
	return nil, errors.New("the in-tree FUSE server needs linux amd64 or arm64")
}
