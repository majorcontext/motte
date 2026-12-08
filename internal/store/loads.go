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
		load, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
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
