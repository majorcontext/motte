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
	pod        pod
	handoff    string
	endpoint   string
	cacheDir   string
	stopPlugin func()
}

type csiTakeoverWire struct {
	request func(context.Context, *boundOwner) (bool, error)
}

var errTakeoverArch = errors.New("the plugin takeover needs linux on amd64 or arm64")

func checkTakeoverArch(takeover bool) error {
	if takeover {
		return errTakeoverArch
	}
	return nil
}

func wireCSITakeover(_ context.Context, e csiTakeoverEnv) (*csiTakeoverWire, error) {
	if err := checkTakeoverArch(e.takeover); err != nil {
		return nil, err
	}
	return &csiTakeoverWire{request: func(context.Context, *boundOwner) (bool, error) { return false, errTakeoverArch }}, nil
}

func (*csiTakeoverWire) serving(int) {}

func (*csiTakeoverWire) takeoverState() string { return takeoverOff }

func (*csiTakeoverWire) stop() {}
