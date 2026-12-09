package store

import (
	"errors"
	"sync/atomic"

	"go.majorcontext.com/motte/internal/npack"
)

var NativeFallbackReasons = [...]string{"objects", "budget", "load", "cap", "coverage"}

const (
	fallbackObjects = iota
	fallbackBudget
	fallbackLoad
	fallbackCap
	fallbackCoverage
)

type NativeStats struct {
	Writes, WriteObjects, WriteBytes int64
	Fallbacks                        [len(NativeFallbackReasons)]int64
	AheadReads, BodyReads            int64
	AheadSkipped                     int64
	CopyRuns, CopyRunBytes           int64
	CopyObjects, CopyBytes           int64
	Corruptions                      int64
}

type nativeCounters struct {
	writes, writeObjects, writeBytes atomic.Int64
	fallbacks                        [len(NativeFallbackReasons)]atomic.Int64
	aheadReads, bodyReads            atomic.Int64
	aheadSkipped                     atomic.Int64
	copyRuns, copyRunBytes           atomic.Int64
	copyObjects, copyBytes           atomic.Int64
	corruptions                      atomic.Int64
}

func (s *Service) NativeStats() NativeStats {
	c := &s.nst
	out := NativeStats{
		Writes: c.writes.Load(), WriteObjects: c.writeObjects.Load(), WriteBytes: c.writeBytes.Load(),
		AheadReads: c.aheadReads.Load(), BodyReads: c.bodyReads.Load(), AheadSkipped: c.aheadSkipped.Load(),
		CopyRuns: c.copyRuns.Load(), CopyRunBytes: c.copyRunBytes.Load(),
		CopyObjects: c.copyObjects.Load(), CopyBytes: c.copyBytes.Load(),
		Corruptions: c.corruptions.Load(),
	}
	for i := range c.fallbacks {
		out.Fallbacks[i] = c.fallbacks[i].Load()
	}
	return out
}

func (s *Service) nativeErr(err error) error {
	if errors.Is(err, npack.ErrCorrupt) || errors.Is(err, npack.ErrNotFound) {
		s.nst.corruptions.Add(1)
	}
	return nativeErr(err)
}
