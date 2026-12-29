package store

import (
	"context"
	"errors"
	"time"

	"golang.org/x/sync/singleflight"

	"go.majorcontext.com/motte/internal/bucket"
)

var errLoadsStopped = errors.New("store: shared loads stopped")

// shared runs fn as the one flight of key. Requests that ask for key together share the flight, so the flight drops
// the cancel of ctx, keeps its values, and ends at timeout or when StopLoads cancels it.
func (s *Service) shared(ctx context.Context, key string, timeout time.Duration, fn func(context.Context) (any, error)) <-chan singleflight.Result {
	slot, _ := ctx.Value(slotKey{}).(func(context.Context) (func(), error))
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
		// flights of their own, so a request never joins one: it reads the range again at worst. The same goes for the
		// marks of a read ahead and of a bulk request: a request that joins an index load must not wait behind their bounds.
		load, cancel := context.WithTimeout(context.WithValue(withoutRequest(ctx), historyReadsKey{}, nil), timeout)
		load = bucket.WithBulk(bucket.WithAhead(load, false), false)
		defer cancel()
		defer context.AfterFunc(s.loadCtx, cancel)()
		if slot != nil {
			release, err := slot(load)
			if err != nil {
				return nil, err
			}
			defer release()
		}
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

// withoutRequest drops the cancel of ctx and the values that tie a flight to the request that started it: a flight
// outlives that request and serves others, so it must not call a closure of the request.
func withoutRequest(ctx context.Context) context.Context {
	return context.WithValue(context.WithValue(context.WithoutCancel(ctx), deepKey{}, nil), slotKey{}, nil)
}

type slotKey struct{}

func withLoadSlot(ctx context.Context, slot func(context.Context) (func(), error)) context.Context {
	return context.WithValue(ctx, slotKey{}, slot)
}
