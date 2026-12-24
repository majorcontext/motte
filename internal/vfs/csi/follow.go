//go:build linux

package csi

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/ctlhost"
	"go.majorcontext.com/motte/internal/vfs/store"
	telemetry "go.majorcontext.com/motte/internal/vfs/tel"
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

// followedHost is a host that served while the plugin followed the cache: the owner steps that wait for the promotion
// run for it once.
type followedHost struct {
	h       *ctlhost.Host
	repo    string
	base    gitpack.SHA
	tel     telemetry.Telemetry
	rebuilt bool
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
	ready        chan struct{}
	readyOnce    sync.Once
	built        map[*ctlhost.Host]*followedHost
	dead         bool
	steps        sync.RWMutex
	onStep       map[string]func()
	exports      sync.WaitGroup
	ending       bool
	attempt      int
}

func (p *NodePlugin) promotedLocked() chan struct{} {
	if p.fol.promoted == nil {
		p.fol.promoted = make(chan struct{})
	}
	return p.fol.promoted
}

func (p *NodePlugin) promotedChan() chan struct{} {
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	return p.promotedLocked()
}

func (p *NodePlugin) readyChan() chan struct{} {
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	if p.fol.ready == nil {
		p.fol.ready = make(chan struct{})
	}
	return p.fol.ready
}

// closeReady ends the wait of the sweep and the eviction, which start only when this process owns the cache and the
// owner steps ran to the end. A failed or cancelled promotion never closes it.
func (p *NodePlugin) closeReady() {
	ch := p.readyChan()
	p.fol.readyOnce.Do(func() {
		close(ch)
		if p.OnReady != nil {
			p.OnReady()
		}
	})
}

// takePromoted marks the cache as owned and returns the hosts that served while the plugin followed. A host that is
// built after it is not among them and takes the normal path. The mark and the list change under one lock, so a host
// belongs to exactly one of the two.
func (p *NodePlugin) takePromoted() map[*ctlhost.Host]*followedHost {
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	ch := p.promotedLocked()
	p.fol.promotedOnce.Do(func() { close(ch) })
	built := p.fol.built
	p.fol.built = nil
	return built
}

func (p *NodePlugin) closePromoted() { p.takePromoted() }

// followBuild reports that the host is built while the plugin follows the cache, and records it for the owner steps.
func (p *NodePlugin) followBuild(h *ctlhost.Host, repo string, base gitpack.SHA, tel telemetry.Telemetry) bool {
	if p.Follow == nil {
		return false
	}
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	select {
	case <-p.promotedLocked():
		return false
	default:
	}
	if p.fol.dead {
		return true
	}
	if p.fol.built == nil {
		p.fol.built = map[*ctlhost.Host]*followedHost{}
	}
	p.fol.built[h] = &followedHost{h: h, repo: repo, base: base, tel: tel}
	return true
}

func (p *NodePlugin) markRebuilt(h *ctlhost.Host) {
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	if f := p.fol.built[h]; f != nil {
		f.rebuilt = true
	}
}

// unfollow drops a host that a failed attach, a rollback or an unpublish ended, so that the list holds live hosts only.
func (p *NodePlugin) unfollow(h *ctlhost.Host) {
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	delete(p.fol.built, h)
}

// dropBuilt ends the tracking when the promotion cannot run any more: nothing will open history for these hosts.
func (p *NodePlugin) dropBuilt() {
	p.fol.mu.Lock()
	defer p.fol.mu.Unlock()
	p.fol.built, p.fol.dead = nil, true
}

// admit lets one owner step start unless the plugin ended: a stop takes the gate for writing after it set the flag, so
// no step starts after the stop saw the gate free. The caller ends the step with the returned function.
func (p *NodePlugin) admit() func() {
	p.fol.steps.RLock()
	p.fol.mu.Lock()
	stopped := p.fol.stopped
	p.fol.mu.Unlock()
	if stopped {
		p.fol.steps.RUnlock()
		return nil
	}
	return p.fol.steps.RUnlock
}

func (p *NodePlugin) stepHook(stage string) {
	p.fol.mu.Lock()
	f := p.fol.onStep[stage]
	p.fol.mu.Unlock()
	if f != nil {
		f()
	}
}

// ownerSteps runs the steps that only the owner of the node cache may take, once after the promotion, in this order:
// the presence sets of the caches that did not flip the store, Prepare of each rebuilt host, and the history directory
// and the hydrate of every host that served while following. Each step of a host runs under the gate of that host, so
// an unpublish that retired the host before the step began leaves it out and one that comes later waits for the step. A
// step that fails is logged and leaves that host without history. It reports whether every step ran: nothing starts
// after Serve began to end.
func (p *NodePlugin) ownerSteps(built map[*ctlhost.Host]*followedHost) bool {
	var live []*followedHost
	for _, f := range built {
		live = append(live, f)
	}
	p.stepHook("reset")
	end := p.admit()
	if end == nil {
		return false
	}
	for _, f := range live {
		f.h.Cache.Promoted()
	}
	end()
	skip := map[*followedHost]bool{}
	for _, f := range live {
		if !f.rebuilt {
			continue
		}
		p.stepHook("prepare")
		if end = p.admit(); end == nil {
			return false
		}
		f.h.Live(func() {
			if err := f.h.Prepare(); err != nil {
				f.tel.LogError(context.Background(), "prepare after the promotion", err)
				skip[f] = true
			}
		})
		end()
	}
	for _, f := range live {
		p.stepHook("history")
		if end = p.admit(); end == nil {
			return false
		}
		if !skip[f] {
			f.h.Live(func() { p.openHistory(context.Background(), f.h, f.repo, f.base, f.tel) })
		}
		end()
	}
	return true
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
// taken leaves the directory to this call. It forgets the hosts but sets no terminal flag: a refused takeover leaves the plugin free
// for a later attempt, which tracks its own hosts.
func (p *NodePlugin) dropFollow() {
	p.fol.mu.Lock()
	ref := p.fol.ref
	p.fol.ref = nil
	p.fol.built = nil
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
		if ok && p.ownerSteps(p.takePromoted()) {
			p.closeReady()
			return
		}
		p.dropBuilt()
	}()
}

// stopPromotion ends a promotion that still runs, waits for it, and keeps a later start out.
func (p *NodePlugin) stopPromotion() {
	p.fol.mu.Lock()
	p.fol.stopped = true
	cancel, done := p.fol.cancel, p.fol.done
	p.fol.mu.Unlock()
	p.stepHook("stopped")
	p.fol.steps.Lock()
	p.fol.steps.Unlock()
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
	p.fence()
	stop()
	p.stopPromotion()
	workers.Wait()
	p.awaitExports()
	if p.Follow != nil {
		p.closeHosts()
	}
	release()
}

// closeHosts closes the host of every workspace volume, without unlinking a path, and the trees of every repos volume, after Done: the new process serves the
// control sockets, and the old process must give the node cache up so that the new process can promote. The plugin
// keeps its volumes; it is frozen and ends.
func (p *NodePlugin) closeHosts() {
	p.mu.Lock()
	var hs []*ctlhost.Host
	var rs []*reposMount
	for _, v := range p.vols {
		if v.repos != nil {
			rs = append(rs, v.repos)
		}
		if v.lay != nil && v.lay.host != nil {
			hs = append(hs, v.lay.host)
		}
	}
	p.mu.Unlock()
	for _, h := range hs {
		h.Handover(true)
		h.Stop()
		h.Close()
	}
	for _, m := range rs {
		m.fs.Close()
	}
}

func (p *NodePlugin) logf(format string, args ...any) {
	if p.Logger != nil {
		p.Logger.Warn(fmt.Sprintf(format, args...))
	}
}
