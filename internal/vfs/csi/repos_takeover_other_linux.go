//go:build linux && !(amd64 || arm64)

package csi

import (
	"context"
	"errors"

	"go.majorcontext.com/motte/internal/vfs/repos"
)

type adoptReposFunc func()

func mountReposIntree(context.Context, *repos.FS, string) (reposServer, error) {
	return nil, errors.New("the in-tree FUSE server needs linux amd64 or arm64")
}
