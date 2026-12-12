//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"go.majorcontext.com/motte/internal/vfs/csi"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/stage"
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

// checkCSITakeoverFlags refuses a start that cannot follow before it asks anything of the system: the takeover moves
// csi.sock only when the endpoint is a file path that the old process can pass, and a path that cleans to another
// string could be checked before READY as one file and served from another after GO. A plugin without the in-tree
// server never follows, so it would restart in a loop.
func checkCSITakeoverFlags(takeover, intree bool, endpoint, handoff string) error {
	if !takeover {
		return nil
	}
	if !intree {
		return errors.New("-takeover needs -fuse-intree")
	}
	for _, p := range []struct{ flag, path string }{{"-endpoint", endpoint}, {"-handoff-socket", handoff}} {
		if !filepath.IsAbs(p.path) || filepath.Clean(p.path) != p.path {
			return fmt.Errorf("-takeover needs %s to be an absolute path with no \"..\", \".\" or doubled slash, got %q", p.flag, p.path)
		}
	}
	if base := filepath.Base(handoff); len(base) > stage.MaxProbeBase {
		return fmt.Errorf("-takeover needs the base name of -handoff-socket to have at most %d bytes, so that the check of the name can dial it through the directory descriptor; %q has %d", stage.MaxProbeBase, base, len(base))
	}
	same, err := sameName(endpoint, handoff)
	if err != nil {
		return err
	}
	if same {
		return fmt.Errorf("-endpoint and -handoff-socket name the same file, %s and %s", endpoint, handoff)
	}
	return nil
}

// sameName reports whether two absolute paths name one directory entry, also when a link in the parent path makes the
// text differ. A parent that does not exist cannot alias another one.
func sameName(a, b string) (bool, error) {
	if a == b {
		return true, nil
	}
	if filepath.Base(a) != filepath.Base(b) {
		return false, nil
	}
	da, err := os.Stat(filepath.Dir(a))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	db, err := os.Stat(filepath.Dir(b))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return os.SameFile(da, db), nil
}

// decideCSIStart reports whether the process follows the owner. Without -takeover it asks nothing, so the start is the
// one without the flag. The proof of the decision is closed at once: the proof that the takeover waits on is taken on
// the connection that sends HELLO.
func decideCSIStart(takeover bool, e csiStartEnv) (bool, error) {
	if !takeover {
		return false, nil
	}
	if err := e.canFollow(); err != nil {
		if free := e.nodeFree(); free != nil {
			return false, fmt.Errorf("this system cannot follow the node cache (%v): %w", err, free)
		}
		logger.Info("-takeover is set but this system cannot follow the node cache; starting cold", "reason", err.Error())
		return false, nil
	}
	if proof := e.prove(); proof != nil {
		proof.Close()
		return true, nil
	}
	if err := e.nodeFree(); err != nil {
		return false, err
	}
	logger.Info("-takeover is set and no plugin serves this node; starting cold")
	return false, nil
}

// boundOwner holds the proof that the check on the request connection made, and is what the promotion waits on.
type boundOwner struct {
	mu sync.Mutex
	p  *store.OwnerProof
}

func (b *boundOwner) set(p *store.OwnerProof) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.p.Close()
	b.p = p
}

func (b *boundOwner) exited(ctx context.Context) error {
	b.mu.Lock()
	p := b.p
	b.mu.Unlock()
	if p == nil {
		return errors.New("no proof of the owner of the node cache was made")
	}
	return p.Exited(ctx)
}

func (b *boundOwner) pid() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.p == nil {
		return 0
	}
	return b.p.PID
}

func (b *boundOwner) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.p.Close()
	b.p = nil
}

// ownerCheck is the check that runs on the connection that sends HELLO, before it: the process on that connection must
// hold the node cache. It proves the owner with the handle that the connection gives, so the number of an ended process
// cannot name another one. Where the kernel gives no handle, the proof opens one from the number; the takeover is still
// safe, because GO needs the same live peer on the connection, and the connection ends when the owner does.
func ownerCheck(cacheDir string, prove func(dir string, pid, pidfd int) *store.OwnerProof, b *boundOwner) func(lower.GroupPeer) error {
	return func(peer lower.GroupPeer) error {
		proof := prove(cacheDir, peer.PID, peer.PidFD)
		if proof == nil {
			return fmt.Errorf("process %d answers the handoff socket and does not own the node cache", peer.PID)
		}
		b.set(proof)
		return nil
	}
}

// startCSI runs the start of the plugin: the decision, then the takeover when it follows, then serve. A takeover that
// the old plugin refused or that did not take ends the start with an error and never reaches serve, because a process
// that followed must not serve half-followed: the container restarts and the next start decides again. The error
// carries the reason and the caller logs it once.
func startCSI(ctx context.Context, takeover bool, e csiStartEnv, p *csi.NodePlugin, cacheDir string, request func(context.Context, *boundOwner) (bool, error), serve func(context.Context, int) error) error {
	follow, err := decideCSIStart(takeover, e)
	if err != nil {
		return err
	}
	if !follow {
		return serve(ctx, 0)
	}
	scratch, err := store.NewFollowerScratch(cacheDir)
	if err != nil {
		return err
	}
	b := &boundOwner{}
	defer b.close()
	p.Follow = &csi.Follow{Scratch: scratch, Exited: b.exited, Report: logPromote}
	taken, err := request(ctx, b)
	if !taken {
		p.Follow = nil
		if err == nil {
			err = errors.New("the old plugin ended before it handed over")
		}
		return fmt.Errorf("takeover: %w", err)
	}
	return serve(ctx, b.pid())
}
