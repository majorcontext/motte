//go:build linux && !amd64 && !arm64

package main

import (
	"context"
	"errors"
	"log/slog"

	"go.majorcontext.com/motte/internal/vfs/csi"
)

type csiTakeoverEnv struct {
	p          *csi.NodePlugin
	logger     *slog.Logger
	takeover   bool
	state      string
	ident      string
	handoff    string
	endpoint   string
	cacheDir   string
	stopPlugin func()
}

type csiTakeoverWire struct {
	request func(context.Context, *boundOwner) (bool, error)
}

var errTakeoverArch = errors.New("the plugin takeover needs linux on amd64 or arm64")

func wireCSITakeover(_ context.Context, e csiTakeoverEnv) (*csiTakeoverWire, error) {
	if e.takeover {
		return nil, errTakeoverArch
	}
	return &csiTakeoverWire{request: func(context.Context, *boundOwner) (bool, error) { return false, errTakeoverArch }}, nil
}

func (*csiTakeoverWire) serving(int) {}

func (*csiTakeoverWire) stop() {}
