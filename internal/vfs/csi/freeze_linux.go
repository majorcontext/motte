//go:build linux

package csi

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// enterCall counts a publish or an unpublish in flight. While the plugin is frozen it answers Aborted, which the
// kubelet retries.
func (p *NodePlugin) enterCall() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.owner != 0 {
		return status.Error(codes.Aborted, "a takeover moves the volumes; retry")
	}
	p.flight++
	return nil
}

func (p *NodePlugin) leaveCall() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.flight--
	if p.flight == 0 && p.idle != nil {
		close(p.idle)
		p.idle = nil
	}
}

// freeze stops new publishes and unpublishes and returns the token of the freeze when the calls in flight ended and every
// volume is ready. Only unfreeze with that token releases it. It fails and releases the freeze when ctx ends first.
func (p *NodePlugin) freeze(ctx context.Context) (uint64, error) {
	p.mu.Lock()
	if p.owner != 0 {
		p.mu.Unlock()
		return 0, status.Error(codes.Aborted, "a takeover already holds the volumes")
	}
	p.seq++
	tok := p.seq
	p.owner = tok
	for {
		if p.flight == 0 && p.allReady() {
			p.mu.Unlock()
			return tok, nil
		}
		if p.idle == nil {
			p.idle = make(chan struct{})
		}
		idle := p.idle
		p.mu.Unlock()
		select {
		case <-idle:
		case <-ctx.Done():
			p.unfreeze(tok)
			return 0, status.Errorf(codes.Aborted, "calls in flight did not end: %v", context.Cause(ctx))
		}
		p.mu.Lock()
	}
}

func (p *NodePlugin) allReady() bool {
	for _, v := range p.vols {
		if !v.ready {
			return false
		}
	}
	return true
}

// unfreeze releases the freeze of tok and thaws the epochs. It does nothing for a token that is not the owner, so a
// second release or the release of an older freeze leaves the current freeze alone.
func (p *NodePlugin) unfreeze(tok uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.owner != tok || tok == 0 {
		return
	}
	p.owner = 0
	for _, v := range p.vols {
		if v.lay != nil {
			v.lay.epoch.Unfreeze()
		}
	}
}

// freezeEpochs stops every rebind of the workspace volumes, so the epochs that a takeover reads are the epochs that the
// new process serves from. Unfreeze lets them move again.
func (p *NodePlugin) freezeEpochs() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, v := range p.vols {
		if v.lay != nil {
			v.lay.epoch.Freeze()
		}
	}
}
