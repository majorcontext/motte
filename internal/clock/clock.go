// Package clock aliases the quartz Clock and adds Real, Or and Wait. Code that takes a Clock waits on it,
// and a test passes a quartz Mock to make that wait take no wall time.
package clock

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/coder/quartz"
)

// Clock reads time and starts timers and tickers.
type Clock = quartz.Clock

// Real returns the clock that follows wall time.
func Real() Clock { return quartz.NewReal() }

// Or returns c, or the real clock when c is nil.
func Or(c Clock) Clock {
	if c == nil {
		return Real()
	}
	return c
}

// Wait blocks for d on c. It returns the error of ctx when ctx ends first.
func Wait(ctx context.Context, c Clock, d time.Duration) error {
	t := c.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

type timeoutCtx struct {
	context.Context
	done     chan struct{}
	once     sync.Once
	deadline time.Time
}

func (c *timeoutCtx) Done() <-chan struct{} { return c.done }

func (c *timeoutCtx) Deadline() (time.Time, bool) { return c.deadline, true }

func (c *timeoutCtx) end() { c.once.Do(func() { close(c.done) }) }

func (c *timeoutCtx) Err() error {
	select {
	case <-c.done:
	default:
		return nil
	}
	err := c.Context.Err()
	if errors.Is(err, context.Canceled) && context.Cause(c.Context) == context.DeadlineExceeded {
		return context.DeadlineExceeded
	}
	return err
}

func WithTimeout(parent context.Context, c Clock, d time.Duration, tags ...string) (context.Context, context.CancelFunc) {
	inner, cancel := context.WithCancelCause(parent)
	at := time.Now().Add(d)
	if p, ok := parent.Deadline(); ok && p.Before(at) {
		at = p
	}
	ctx := &timeoutCtx{Context: inner, done: make(chan struct{}), deadline: at}
	context.AfterFunc(inner, ctx.end)
	t := c.AfterFunc(d, func() {
		cancel(context.DeadlineExceeded)
		ctx.end()
	}, tags...)
	return ctx, func() {
		t.Stop()
		cancel(context.Canceled)
		ctx.end()
	}
}
