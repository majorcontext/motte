package fskit

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/majorcontext/motte/internal/clock"
)

const (
	retryFirst = 250 * time.Millisecond
	retryMax   = 2 * time.Second
	// recoverWindow ends a recovery, whatever it has in flight. The first half is for the dead mount to go and for
	// the mount at the same path; a new path has the rest.
	recoverWindow = 60 * time.Second
	samePathSpan  = recoverWindow / 2
)

// reattach makes the dead mount go, flushes the upper store and mounts again, at the same path and then at a new
// path under StateDir. The server, its socket and the index stay. The window bounds every step.
func (a *Attachment) reattach(ctx context.Context) error {
	start := a.clk.Now()
	rctx, done := a.bounded(ctx, recoverWindow)
	defer done()
	if err := a.retry(rctx, start.Add(samePathSpan), a.unmount); err != nil {
		return err
	}
	if err := a.Attachment.Barrier(rctx); err != nil {
		return err
	}
	path := a.path
	err := a.retry(rctx, start.Add(samePathSpan), func(c context.Context) error { return a.mountOnce(c, path) })
	if err == nil || rctx.Err() != nil {
		return err
	}
	a.paths++
	next := filepath.Join(a.stateDir, "mount", strconv.Itoa(a.paths))
	if err := os.MkdirAll(next, 0o755); err != nil {
		return err
	}
	return a.retry(rctx, start.Add(recoverWindow), func(c context.Context) error { return a.mountOnce(c, next) })
}

// retry repeats f with backoff. Each attempt gets the time that is left before the deadline, so a blocked attempt
// cannot use up the phase that follows. A zero deadline never passes.
func (a *Attachment) retry(ctx context.Context, deadline time.Time, f func(context.Context) error) error {
	delay := retryFirst
	for {
		err := a.attempt(ctx, deadline, f)
		if err == nil || ctx.Err() != nil || !deadline.IsZero() && !a.clk.Now().Before(deadline) {
			return err
		}
		if err := clock.Wait(ctx, a.clk, delay); err != nil {
			return err
		}
		if !deadline.IsZero() && !a.clk.Now().Before(deadline) {
			return err
		}
		delay = min(2*delay, retryMax)
	}
}

func (a *Attachment) attempt(ctx context.Context, deadline time.Time, f func(context.Context) error) error {
	if deadline.IsZero() {
		return f(ctx)
	}
	c, done := a.bounded(ctx, deadline.Sub(a.clk.Now()))
	defer done()
	return f(c)
}

// mountOnce mounts at dir. It first makes sure that no mount of this attachment stands, so a path never replaces
// the record of a live mount, and it unmounts again when the mount is not readable.
func (a *Attachment) mountOnce(ctx context.Context, dir string) error {
	if err := a.unmount(ctx); err != nil {
		return err
	}
	err := a.mountAt(ctx, dir)
	if err != nil {
		_ = a.unmount(ctx)
	}
	return err
}
