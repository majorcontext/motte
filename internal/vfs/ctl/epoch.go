package ctl

import (
	"strconv"
	"sync/atomic"
)

// Epoch is the claim epoch of one mount. The node grants of the mount read it, and the rebind op raises it.
type Epoch struct{ v atomic.Uint64 }

// NewEpoch returns an Epoch that holds e.
func NewEpoch(e uint64) *Epoch {
	ep := &Epoch{}
	ep.v.Store(e)
	return ep
}

// Load returns the epoch in force.
func (e *Epoch) Load() uint64 { return e.v.Load() }

// Raise sets the epoch to to when to is not below it, and returns the epoch in force and whether to was accepted.
func (e *Epoch) Raise(to uint64) (uint64, bool) {
	for {
		cur := e.v.Load()
		if to < cur {
			return cur, false
		}
		if e.v.CompareAndSwap(cur, to) {
			return to, true
		}
	}
}

type epochAnswer struct {
	Epoch uint64 `json:"epoch"`
}

func (s *Server) rebind(rq request) any {
	if rq.Epoch == 0 {
		return invalid("epoch must be 1 or more")
	}
	cur, ok := s.Epoch.Raise(rq.Epoch)
	if !ok {
		return newFailure(CodeClaimLost, "epoch is below the epoch in force "+strconv.FormatUint(cur, 10))
	}
	return epochAnswer{cur}
}
