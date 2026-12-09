package store

import (
	"context"
	"errors"
	"time"

	"golang.org/x/sync/singleflight"
)

var errLoadsStopped = errors.New("store: shared loads stopped")

// shared runs fn as the one flight of key. Requests that ask for key together share the flight, so the flight drops
// the cancel of ctx, keeps its values, and ends at timeout or when StopLoads cancels it.
func (s *Service) shared(ctx context.Context, key string, timeout time.Duration, fn func(context.Context) (any, error)) <-chan singleflight.Result {
	return s.loads.DoChan(key, func() (any, error) {
		s.loadMu.Lock()
		if s.loadsStopped {
			s.loadMu.Unlock()
			return nil, errLoadsStopped
		}
		s.loadRuns.Add(1)
		s.loadMu.Unlock()
		defer s.loadRuns.Done()
		// A shared load of an index serves every caller, so it reads on the budget of requests: on the share of builds,
		// a request that joins a load that a build started would wait behind the builds. A read of a range of a pack
		// puts the mark back, or the reads of builds would not take the share at all, and builds read their ranges in
		// flights of their own, so a request never joins one: it reads the range again at worst.
		load, cancel := context.WithTimeout(context.WithValue(context.WithoutCancel(ctx), historyReadsKey{}, nil), timeout)
		defer cancel()
		defer context.AfterFunc(s.loadCtx, cancel)()
		return fn(load)
	})
}

// StopLoads cancels the shared loads, refuses new ones, and waits until each has returned.
func (s *Service) StopLoads() {
	s.loadMu.Lock()
	s.loadsStopped = true
	s.loadMu.Unlock()
	s.loadStop()
	s.loadRuns.Wait()
}
