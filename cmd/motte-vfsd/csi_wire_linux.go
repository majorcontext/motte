//go:build linux && (amd64 || arm64)

package main

import (
	"context"
	"errors"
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
	pod        pod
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
		if holdStep != nil {
			p.BeforeReady = func() { holdStep(ctx, "copied") }
		}
		if t, ok := p.Transport.(*fuseoverlay.Transport); ok {
			t.Predecessor = func() (fuseoverlay.Predecessor, error) {
				if holdStep != nil {
					holdStep(ctx, "copy")
				}
				return b.predecessor()
			}
		}
		// Until GO the old plugin serves on, so a record that cannot be written costs nothing here. After GO it would.
		if err := e.pod.markServed(); err != nil {
			return false, err
		}
		taken, err := p.RequestTakeover(ctx, e.handoff, e.endpoint, p.NewRebuilder(), lower.WithGroupPeer(ownerCheck(e.cacheDir, store.ProveOwnerOf, b)))
		if !taken {
			err = errors.Join(err, e.pod.neverServed())
		}
		return taken, err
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
	gs.Debugf = func(format string, args ...any) { e.logger.Debug(fmt.Sprintf(format, args...)) }
	gs.Deadline = groupDeadline
	gs.BeforeGO = e.pod.markServed
	srv, err := newCSIHandoff(e.handoff, gs, taken)
	if err != nil {
		return nil, err
	}
	w.srv = srv
	p.Bound = func() error {
		// A follower has its record since before the takeover, and an error here would end it with its volumes.
		if p.Follow == nil {
			if err := e.pod.confirmServed(); err != nil {
				return err
			}
		}
		return srv.bound(ctx)
	}
	p.Ending = srv.fence
	return w, nil
}

func (w *csiTakeoverWire) serving(predecessor int) {
	if w.srv != nil && w.p.Follow != nil {
		w.srv.exited, w.srv.predecessor = w.p.Follow.Exited, predecessor
	}
}

// takeoverState is the word of the status for the takeover server of this plugin.
func (w *csiTakeoverWire) takeoverState() string {
	if w.srv == nil {
		return takeoverOff
	}
	return w.srv.word()
}

func (w *csiTakeoverWire) stop() {
	if w.srv != nil {
		w.srv.stop()
	}
}

func checkTakeoverArch(bool) error { return nil }
