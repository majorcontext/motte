//go:build linux

package csi

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.majorcontext.com/motte/internal/vfs/store"
)

// Follow configures a plugin that follows the node cache.
type Follow struct {
	// Scratch is the private directory of the follower, from store.NewFollowerScratch. The plugin owns it once Follow
	// passes validateFollow, at the first RequestTakeover or Serve: it is removed when the plugin gives the follower hold
	// up, and when the hold cannot be taken. A Follow that fails validateFollow leaves the directory to the caller.
	Scratch string
	// Exited returns when the process that owns the cache has ended, or an error when ctx ends first; it must honor
	// ctx. The caller keeps the OwnerProof that it comes from open through the takeover and until Serve returns.
	Exited func(context.Context) error
	// Report receives the outcome of the promotion: "timeout" once, then "promoted" or "failed". Nil logs it.
	Report func(outcome string, waited time.Duration, err error)
}

type followRef struct {
	promote func(context.Context, func(context.Context) error) error
	release func()
}

// followState is the lifecycle of the follower cache. One lock guards the plugin-owned hold, the start of the
// promotion and its stop, so a stop never misses a promotion that is starting. An export counts in exports from before
// the sender writes GO until its Rollback, or until its Done closed the hosts, and the end of Serve waits for the count,
// so that Serve does not return, and the process does not end, under hosts that a takeover still closes. attempt makes
// one RequestTakeover own the hold: only the attempt that took it drops it, and a committed one is never repeated.
type followState struct {
	mu           sync.Mutex
	promoted     chan struct{}
	promotedOnce sync.Once
	ref          *followRef
	cancel       context.CancelFunc
	done         chan struct{}
	started      bool
	stopped      bool
	exports      sync.WaitGroup
	ending       bool
	attempt      int
}

func (p *NodePlugin) promotedChan() chan struct{} {
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	if p.fol.promoted == nil {
		p.fol.promoted = make(chan struct{})
	}
	return p.fol.promoted
}

func (p *NodePlugin) closePromoted() {
	ch := p.promotedChan()
	p.fol.promotedOnce.Do(func() { close(ch) })
}

// following reports that the plugin follows the node cache of another process.
func (p *NodePlugin) following() bool {
	if p.Follow == nil {
		return false
	}
	select {
	case <-p.promotedChan():
		return false
	default:
		return true
	}
}

func (p *NodePlugin) validateFollow() error {
	f := p.Follow
	if f.Scratch == "" || !filepath.IsAbs(f.Scratch) || f.Exited == nil {
		return errors.New("csi: Follow needs an absolute scratch directory and a way to wait for the owner")
	}
	return nil
}

// holdFollow takes the one follower hold of the plugin on the node cache, before the takeover adopts anything. The hold
// lasts until Serve ends, or until a takeover that the old process did not take drops it, so the store of the cache
// does not go away when the last host closes: a plugin with no workspace volume still owns the cache after the promotion.
func (p *NodePlugin) holdFollow() error {
	if err := p.validateFollow(); err != nil {
		return err
	}
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	if p.fol.ref != nil {
		return nil
	}
	promote, release, err := store.FollowNodeCache(filepath.Join(p.StateDir, "cache"), p.Follow.Scratch)
	if err != nil {
		_ = os.RemoveAll(p.Follow.Scratch)
		return err
	}
	p.fol.ref = &followRef{promote, release}
	return nil
}

// useFollow checks that a takeover took the hold, because Serve never opens a follower of its own.
func (p *NodePlugin) useFollow() error {
	if err := p.validateFollow(); err != nil {
		return err
	}
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	if p.fol.ref == nil {
		return errors.New("csi: the plugin follows the node cache and holds none; a process that has no takeover must not set Follow")
	}
	return nil
}

// dropFollow gives the hold up. The last release of the store removes the scratch directory, and a hold that was never
// taken leaves the directory to this call.
func (p *NodePlugin) dropFollow() {
	p.fol.mu.Lock()
	ref := p.fol.ref
	p.fol.ref = nil
	p.fol.mu.Unlock()
	switch {
	case ref != nil:
		ref.release()
	case p.Follow != nil && filepath.IsAbs(p.Follow.Scratch):
		_ = os.RemoveAll(p.Follow.Scratch)
	}
}

// startPromotion makes this process the owner of the node cache after SERVING: the old process holds the lock until it
// ends, and the hosts read from the store until then. The proof of the owner (its pidfd turns readable, and the lock
// is then free) comes before the first owner-only step. It does nothing for a plugin that does not follow.
func (p *NodePlugin) startPromotion() {
	f := p.Follow
	p.fol.mu.Lock()
	if f == nil || p.fol.ref == nil || p.fol.started || p.fol.stopped {
		p.fol.mu.Unlock()
		return
	}
	ref := p.fol.ref
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	p.fol.started, p.fol.cancel, p.fol.done = true, cancel, done
	p.fol.mu.Unlock()
	report := f.Report
	if report == nil {
		report = func(outcome string, waited time.Duration, err error) {
			p.logf("the node cache promotion: %s after %s: %v", outcome, waited, err)
		}
	}
	go func() {
		defer close(done)
		defer cancel()
		ok := false
		store.PromoteLoop(ctx, func(c context.Context) error {
			err := ref.promote(c, f.Exited)
			ok = err == nil
			return err
		}, report)
		if ok {
			p.closePromoted()
		}
	}()
}

// stopPromotion ends a promotion that still runs, waits for it, and keeps a later start out.
func (p *NodePlugin) stopPromotion() {
	p.fol.mu.Lock()
	p.fol.stopped = true
	cancel, done := p.fol.cancel, p.fol.done
	p.fol.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

const (
	attemptNone = iota
	attemptRunning
	attemptCommitted
)

func (p *NodePlugin) claimAttempt() error {
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	if p.fol.attempt != attemptNone {
		return errors.New("csi: a takeover is running or took already")
	}
	p.fol.attempt = attemptRunning
	return nil
}

func (p *NodePlugin) finishAttempt(taken bool) {
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	p.fol.attempt = attemptNone
	if taken {
		p.fol.attempt = attemptCommitted
	}
}

func (p *NodePlugin) beginExport() error {
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	if p.fol.ending {
		return errors.New("csi: the plugin ends")
	}
	p.fol.exports.Add(1)
	return nil
}

func (p *NodePlugin) endExport() { p.fol.exports.Done() }

// awaitExports waits for the exports that began, and keeps a later one out.
func (p *NodePlugin) awaitExports() {
	p.fol.mu.Lock()
	p.fol.ending = true
	p.fol.mu.Unlock()
	p.fol.exports.Wait()
}

// endServe is the end of Serve. The order matters: the workers that use the cache end, then every export that began is
// over (a committed Done closes the hosts of the old process), then a following plugin closes the hosts of its adopted
// volumes without unlinking a path, and only then the hold on the node cache goes.
func (p *NodePlugin) endServe(stop context.CancelFunc, workers *sync.WaitGroup, release func()) {
	stop()
	p.stopPromotion()
	workers.Wait()
	p.awaitExports()
	if p.Follow != nil {
		p.closeHosts()
	}
	release()
}
