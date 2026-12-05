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

// supervise recovers from each loss of the module. It sees every loss because it compares the count of ended
// connections with the count that it handled, and it stops when ctx ends. When a recovery fails, it detaches the
// workspace, which flushes the upper store.
func (a *Attachment) supervise(ctx context.Context) {
	defer close(a.supDone)
	handled := 0
	for ctx.Err() == nil {
		if ended := a.srv.Ended(); ended > handled {
			handled = ended
			if a.srv.Live() == 0 {
				if err := a.reattach(ctx); err != nil && ctx.Err() == nil {
					_ = a.detach(ctx)
					return
				}
				continue
			}
		}
		select {
		case <-a.srv.Changes():
		case <-ctx.Done():
		}
	}
}

// reattach makes the dead mount go, flushes the upper store and mounts again, at the same path and then at a new
// path under StateDir. The server, its socket and the index stay. The window bounds every step.
func (a *Attachment) reattach(ctx context.Context) error {
	start := a.clk.Now()
	rctx, done := a.bounded(ctx, recoverWindow)
	defer done()
	if err := a.retry(rctx, start.Add(samePathSpan), a.dropMount); err != nil {
		return err
	}
	if err := a.Attachment.Barrier(rctx); err != nil {
		return err
	}
	a.mu.Lock()
	path := a.path
	a.mu.Unlock()
	err := a.retry(rctx, start.Add(samePathSpan), func(c context.Context) error { return a.mountOnce(c, path) })
	if err == nil || rctx.Err() != nil {
		return err
	}
	a.mu.Lock()
	a.paths++
	next := filepath.Join(a.stateDir, "mount", strconv.Itoa(a.paths))
	a.mu.Unlock()
	if err := os.MkdirAll(next, 0o755); err != nil {
		return err
	}
	return a.retry(rctx, start.Add(recoverWindow), func(c context.Context) error { return a.mountOnce(c, next) })
}

// retry repeats f with backoff. A zero deadline never passes.
func (a *Attachment) retry(ctx context.Context, deadline time.Time, f func(context.Context) error) error {
	delay := retryFirst
	for {
		err := f(ctx)
		if err == nil || ctx.Err() != nil || !deadline.IsZero() && !a.clk.Now().Before(deadline) {
			return err
		}
		if err := clock.Wait(ctx, a.clk, delay); err != nil {
			return err
		}
		delay = min(2*delay, retryMax)
	}
}

func (a *Attachment) dropMount(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.unmountLocked(ctx)
}

// mountOnce mounts at dir. It first makes sure that no mount of this attachment stands, so a path never replaces
// the record of a live mount, and it unmounts again when the mount is not readable.
func (a *Attachment) mountOnce(ctx context.Context, dir string) error {
	if err := a.dropMount(ctx); err != nil {
		return err
	}
	err := a.mountAt(ctx, dir)
	if err != nil {
		_ = a.dropMount(ctx)
	}
	return err
}
