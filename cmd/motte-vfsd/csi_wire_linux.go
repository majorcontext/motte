//go:build linux && (amd64 || arm64)

package main

import (
	"context"
	"fmt"
	"log/slog"

	"go.majorcontext.com/motte/internal/vfs/csi"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport/fuseoverlay"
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
	srv     *csiHandoff
	p       *csi.NodePlugin
}

func wireCSITakeover(ctx context.Context, e csiTakeoverEnv) (*csiTakeoverWire, error) {
	p := e.p
	w := &csiTakeoverWire{p: p}
	w.request = func(ctx context.Context, b *boundOwner) (bool, error) {
		if t, ok := p.Transport.(*fuseoverlay.Transport); ok {
			t.Predecessor = b.predecessor
		}
		return p.RequestTakeover(ctx, e.handoff, e.endpoint, p.NewRebuilder(), lower.WithGroupPeer(ownerCheck(e.cacheDir, store.ProveOwnerOf, b)))
	}
	if !e.takeover {
		return w, nil
	}
	taken := func() {
		if holdStep != nil {
			holdStep(ctx, "taken")
		}
		e.stopPlugin()
	}
	gs := p.TakeoverServer(func(format string, args ...any) { e.logger.Warn(fmt.Sprintf(format, args...)) })
	gs.BeforeGO = func() error {
		if err := markSuperseded(e.state, e.ident); err != nil {
			return fmt.Errorf("record the takeover before GO: %w", err)
		}
		return nil
	}
	gs.OnRollback = func() { unmarkSuperseded(e.state, e.ident) }
	srv, err := newCSIHandoff(e.handoff, gs, taken)
	if err != nil {
		return nil, err
	}
	w.srv = srv
	p.Bound = func() error { return srv.bound(ctx) }
	p.Ending = srv.fence
	return w, nil
}

func (w *csiTakeoverWire) serving(predecessor int) {
	if w.srv != nil && w.p.Follow != nil {
		w.srv.exited, w.srv.predecessor = w.p.Follow.Exited, predecessor
	}
}

func (w *csiTakeoverWire) stop() {
	if w.srv != nil {
		w.srv.stop()
	}
}

func checkTakeoverArch(bool) error { return nil }
