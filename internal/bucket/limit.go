package bucket

import (
	"context"
	"time"

	"golang.org/x/sync/semaphore"
)

const (
	// DefaultReads is the most reads of an object store that a service has at work at the same time. Object stores
	// throttle a high fan-out of reads on one prefix.
	DefaultReads = 256
	// ReservedReads is the part of DefaultReads that reads ahead leave free, so a read that a caller waits on does not
	// queue behind the read ahead of many cold streams. The other reads of bulk requests use half of it at most.
	ReservedReads = 32
)

// Slots are the read permits of a service.
type Slots struct{ all, bulk, ahead *semaphore.Weighted }

// NewSlots returns reads permits. The reads under WithAhead hold at most reads-reserved of them together, and those
// with the reads under WithBulk at most reads-reserved/2, so the rest serves only the reads of small requests.
func NewSlots(reads, reserved int64) *Slots {
	return &Slots{semaphore.NewWeighted(reads), semaphore.NewWeighted(reads - reserved/2), semaphore.NewWeighted(reads - reserved)}
}

type (
	aheadKey struct{}
	bulkKey  struct{}
	waitKey  struct{}
)

// WithAhead sets whether the reads under ctx read ahead of what a caller waits on. Such reads leave the reserved
// permits free.
func WithAhead(ctx context.Context, ahead bool) context.Context {
	return context.WithValue(ctx, aheadKey{}, ahead)
}

// Ahead reports whether ctx has the mark of WithAhead.
func Ahead(ctx context.Context) bool {
	ahead, _ := ctx.Value(aheadKey{}).(bool)
	return ahead
}

// WithBulk sets whether the reads under ctx serve a bulk request, such as a stream of thousands of blobs.
func WithBulk(ctx context.Context, bulk bool) context.Context {
	return context.WithValue(ctx, bulkKey{}, bulk)
}

// Bulk reports whether ctx has the mark of WithBulk.
func Bulk(ctx context.Context) bool {
	bulk, _ := ctx.Value(bulkKey{}).(bool)
	return bulk
}

// WithPermitWait returns ctx whose reads report to waited each wait for a permit of Limit that was not free.
func WithPermitWait(ctx context.Context, waited func(time.Duration)) context.Context {
	return context.WithValue(ctx, waitKey{}, waited)
}

// Limit returns a store whose Get and GetRange hold one permit of slots from the start of the call to its return. A
// caller that hedges puts Limit below the hedge, on each store that it hedges over with the same slots, so a permit
// covers one physical read, and a read that was cancelled holds its permit until the store has stopped it.
func Limit(s Store, slots *Slots) Store { return limited{s, slots} }

type limited struct {
	Store
	slots *Slots
}

func (l limited) Unwrap() Store { return l.Store }

// acquire takes the permit that every read shares last, so a read that waits for the bound of the reads ahead
// holds none that another read could use.
func (l limited) acquire(ctx context.Context) (func(), error) {
	need := []*semaphore.Weighted{l.slots.all}
	switch {
	case Ahead(ctx):
		need = []*semaphore.Weighted{l.slots.ahead, l.slots.bulk, l.slots.all}
	case Bulk(ctx):
		need = []*semaphore.Weighted{l.slots.bulk, l.slots.all}
	}
	for i, s := range need {
		if ctx.Err() == nil && s.TryAcquire(1) {
			continue
		}
		start := time.Now()
		err := s.Acquire(ctx, 1)
		if waited, _ := ctx.Value(waitKey{}).(func(time.Duration)); waited != nil {
			waited(time.Since(start))
		}
		if err != nil {
			releaseAll(need[:i])
			return nil, err
		}
	}
	return func() { releaseAll(need) }, nil
}

func releaseAll(held []*semaphore.Weighted) {
	for _, s := range held {
		s.Release(1)
	}
}

func (l limited) Get(ctx context.Context, key string) ([]byte, error) {
	release, err := l.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return l.Store.Get(ctx, key)
}

func (l limited) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	release, err := l.acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return l.Store.GetRange(ctx, key, off, n)
}
