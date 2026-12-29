package ctl

import (
	"strconv"
	"sync"
	"sync/atomic"
)

// Epoch is the claim epoch of one mount. The node grants of the mount read it, and the rebind op raises it.
type Epoch struct {
	v      atomic.Uint64
	mu     sync.Mutex
	frozen bool
}

// NewEpoch returns an Epoch that holds e.
func NewEpoch(e uint64) *Epoch {
	ep := &Epoch{}
	ep.v.Store(e)
	return ep
}

// Load returns the epoch in force.
func (e *Epoch) Load() uint64 { return e.v.Load() }

// Freeze stops every Raise until Unfreeze, so a takeover reads an epoch that no rebind moves. It returns after a Raise in
// progress ended.
func (e *Epoch) Freeze() { e.mu.Lock(); e.frozen = true; e.mu.Unlock() }

// Unfreeze lets Raise move the epoch again.
func (e *Epoch) Unfreeze() { e.mu.Lock(); e.frozen = false; e.mu.Unlock() }

// Outcome is what Rebind decided.
type Outcome int

const (
	// Raised means the epoch is now to.
	Raised Outcome = iota
	// Stale means to is below the epoch in force.
	Stale
	// Held means a takeover froze the epoch.
	Held
)

// Rebind decides in one critical section whether to is accepted, stale or held by a freeze, and returns the epoch in
// force after it.
func (e *Epoch) Rebind(to uint64) (uint64, Outcome) {
	e.mu.Lock()
	defer e.mu.Unlock()
	cur := e.v.Load()
	switch {
	case e.frozen:
		return cur, Held
	case to < cur:
		return cur, Stale
	}
	e.v.Store(to)
	return to, Raised
}

// Raise sets the epoch to to when to is not below it and no freeze holds it, and returns the epoch in force and
// whether to was accepted.
func (e *Epoch) Raise(to uint64) (uint64, bool) {
	cur, r := e.Rebind(to)
	return cur, r == Raised
}

type epochAnswer struct {
	Epoch uint64 `json:"epoch"`
}

func (s *Server) rebind(rq request) any {
	if rq.Epoch == 0 {
		return invalid("epoch must be 1 or more")
	}
	// The epoch in force never goes down, so a request at or below it moves nothing and needs no grant.
	if s.AllowRebind != nil && rq.Epoch > s.Epoch.Load() {
		if err := s.AllowRebind(rq.Grant, rq.Epoch); err != nil {
			return newFailure(CodeForbidden, err.Error())
		}
	}
	cur, r := s.Epoch.Rebind(rq.Epoch)
	switch r {
	case Held:
		return newFailure(CodeBusy, "a takeover holds the epoch; retry")
	case Stale:
		return newFailure(CodeClaimLost, "epoch is below the epoch in force "+strconv.FormatUint(cur, 10))
	}
	return epochAnswer{cur}
}
