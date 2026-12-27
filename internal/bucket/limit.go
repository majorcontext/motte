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
	// queue behind the read ahead of many cold streams.
	ReservedReads = 16
)

// Slots are the read permits of a service.
type Slots struct{ all, ahead *semaphore.Weighted }

// NewSlots returns reads permits. The reads under WithAhead hold at most reads-reserved of them together.
func NewSlots(reads, reserved int64) *Slots {
	return &Slots{semaphore.NewWeighted(reads), semaphore.NewWeighted(reads - reserved)}
}

type (
	useKey  struct{}
	waitKey struct{}
)

// use is how the reads of a context take permits.
type use struct {
	share         *semaphore.Weighted
	yields, ahead bool
}

func useOf(ctx context.Context) use {
	u, _ := ctx.Value(useKey{}).(use)
	return u
}

// WithShare returns ctx whose reads hold at most n permits of Limit at the same time, all together.
func WithShare(ctx context.Context, n int64) context.Context {
	u := useOf(ctx)
	u.share = semaphore.NewWeighted(n)
	return context.WithValue(ctx, useKey{}, u)
}

// WithYield marks the reads under ctx as reads that can wait where the reads of other requests must not.
func WithYield(ctx context.Context) context.Context {
	u := useOf(ctx)
	u.yields = true
	return context.WithValue(ctx, useKey{}, u)
}

// WithAhead is WithYield for reads ahead of what a caller waits on, which leave the reserved permits free.
func WithAhead(ctx context.Context) context.Context {
	u := useOf(ctx)
	u.yields, u.ahead = true, true
	return context.WithValue(ctx, useKey{}, u)
}

// WithUseOf returns ctx with the share and the mark of from in place of its own.
func WithUseOf(ctx, from context.Context) context.Context {
	return context.WithValue(ctx, useKey{}, useOf(from))
}

// Yields reports whether ctx has the mark of WithYield or WithAhead.
func Yields(ctx context.Context) bool { return useOf(ctx).yields }

// WithPermitWait returns ctx whose reads report to waited each wait for a permit of Limit that was not free. The wait
// for the share of the caller counts too.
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

// acquire takes the permit that every read shares last, so a read that waits for its share or for the bound of the
// reads ahead holds none that another read could use.
func (l limited) acquire(ctx context.Context) (func(), error) {
	need, u := make([]*semaphore.Weighted, 0, 3), useOf(ctx)
	if u.share != nil {
		need = append(need, u.share)
	}
	if u.ahead {
		need = append(need, l.slots.ahead)
	}
	need = append(need, l.slots.all)
	for i, s := range need {
		if s.TryAcquire(1) {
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
