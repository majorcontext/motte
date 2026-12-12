//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"

	"go.majorcontext.com/motte/internal/vfs/csi"
	"go.majorcontext.com/motte/internal/vfs/store"
)

// csiStartEnv holds what the start of the plugin asks the system. A start with -takeover never serves beside a live
// plugin: it follows the one that it proves as the owner, or it starts cold only when nothing uses the node.
type csiStartEnv struct {
	canFollow    func() error
	prove        func() *store.OwnerProof
	endpointLive func() (bool, error)
	cacheHeld    func() (bool, error)
}

var errNodeInUse = errors.New("a live plugin serves this node and answers no takeover: it has no takeover server or does not own the node cache")

// nodeFree fails when a live process serves the endpoint or holds the node cache, and when it cannot tell: a cold Serve
// beside such a process would fight it for both.
func (e csiStartEnv) nodeFree() error {
	live, err := e.endpointLive()
	if err != nil {
		return err
	}
	held, err := e.cacheHeld()
	if err != nil {
		return err
	}
	if live || held {
		return errNodeInUse
	}
	return nil
}

// decideCSIStart returns the proof of the owner when the process follows it, and nil when the process starts cold.
// Without -takeover it asks nothing, so the start is the one without the flag.
func decideCSIStart(takeover bool, e csiStartEnv) (*store.OwnerProof, error) {
	if !takeover {
		return nil, nil
	}
	if err := e.canFollow(); err != nil {
		if free := e.nodeFree(); free != nil {
			return nil, fmt.Errorf("this system cannot follow the node cache (%v): %w", err, free)
		}
		logger.Info("-takeover is set but this system cannot follow the node cache; starting cold", "reason", err.Error())
		return nil, nil
	}
	if proof := e.prove(); proof != nil {
		return proof, nil
	}
	if err := e.nodeFree(); err != nil {
		return nil, err
	}
	logger.Info("-takeover is set and no plugin serves this node; starting cold")
	return nil, nil
}

// startCSI runs the start of the plugin: the decision, then the takeover when it follows, then serve. A takeover that
// the old plugin refused or that did not take ends the start with an error and never reaches serve, because a process
// that followed must not serve half-followed: the container restarts and the next start decides again.
func startCSI(ctx context.Context, takeover bool, e csiStartEnv, p *csi.NodePlugin, cacheDir string, request func(context.Context) (bool, error), serve func(context.Context) error) error {
	proof, err := decideCSIStart(takeover, e)
	if err != nil {
		logger.Error("the plugin does not start", "error", err.Error())
		return err
	}
	if proof == nil {
		return serve(ctx)
	}
	defer proof.Close()
	scratch, err := store.NewFollowerScratch(cacheDir)
	if err != nil {
		return err
	}
	p.Follow = &csi.Follow{Scratch: scratch, Exited: proof.Exited, Report: logPromote}
	taken, err := request(ctx)
	if !taken {
		p.Follow = nil
		if err == nil {
			err = errors.New("the old plugin ended before it handed over")
		}
		logger.Error("the takeover did not take; the plugin exits and the container restarts", "error", err.Error())
		return fmt.Errorf("takeover: %w", err)
	}
	return serve(ctx)
}
