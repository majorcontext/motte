//go:build linux && !amd64 && !arm64

package main

import (
	"context"
	"errors"
	"net"
	"os"

	"go.majorcontext.com/motte/internal/vfs/lower"
)

type intreeOpts struct {
	mnt         string
	nodeLog     string
	handoffSock string
	ctlSock     string
	uid         int
	peer        int
	exited      func(context.Context) error
	gone        func() bool
}

var errIntree = errors.New("-fuse-intree needs linux on amd64 or arm64")

func intreeSupported() error { return errIntree }

func startIntree(context.Context, *lower.VFS, intreeOpts, bool, func(bool) (func() error, error), func(*os.File, string) error, any) (func() error, func() error, error) {
	return nil, nil, errIntree
}

func probeTakeover(context.Context, string) (int, bool) { return 0, false }

func adoptControl(*os.File, string, string) (net.Listener, error) { return nil, errIntree }
