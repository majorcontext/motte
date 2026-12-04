package bucket

import (
	"context"

	"golang.org/x/sync/semaphore"
)

// DefaultReads is the most reads of an object store that a service has at work at the same time. Object stores
// throttle a high fan-out of reads on one prefix.
const DefaultReads = 256

// Limit returns a store whose Get and GetRange hold one permit of slots from the start of the call to its return. A
// caller that hedges puts Limit below the hedge, on each store that it hedges over with the same slots, so a permit
// covers one physical read, and a read that was cancelled holds its permit until the store has stopped it.
func Limit(s Store, slots *semaphore.Weighted) Store { return limited{s, slots} }

type limited struct {
	Store
	slots *semaphore.Weighted
}

func (l limited) Unwrap() Store { return l.Store }

func (l limited) Get(ctx context.Context, key string) ([]byte, error) {
	if err := l.slots.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer l.slots.Release(1)
	return l.Store.Get(ctx, key)
}

func (l limited) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if err := l.slots.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer l.slots.Release(1)
	return l.Store.GetRange(ctx, key, off, n)
}
