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
	retryFirst  = 250 * time.Millisecond
	retryMax    = 2 * time.Second
	retryWindow = 30 * time.Second
)

// supervise mounts again after the module ends its connection. It stops when ctx ends. When no mount succeeds, it
// detaches the workspace, which flushes the upper store.
func (a *Attachment) supervise(ctx context.Context, connected bool) {
	defer close(a.supDone)
	for ctx.Err() == nil {
		switch live := a.srv.Live(); {
		case live > 0:
			connected = true
		case connected:
			connected = false
			if err := a.reattach(ctx); err != nil && ctx.Err() == nil {
				_ = a.detach(context.Background())
				return
			}
			continue
		}
		select {
		case <-a.srv.Changes():
		case <-ctx.Done():
		}
	}
}

// reattach confirms the loss in the mount table, flushes the upper store and mounts again, at the same path for up
// to retryWindow and then at a new path under StateDir. The server, its socket and the index stay.
func (a *Attachment) reattach(ctx context.Context) error {
	a.mu.Lock()
	if a.mounted {
		if up, _ := a.mnt.Mounted(a.path); !up {
			a.mounted = false
		}
	}
	err := a.unmountLocked(ctx)
	path := a.path
	a.mu.Unlock()
	if err != nil {
		return err
	}
	if err := a.Attachment.Barrier(ctx); err != nil {
		return err
	}
	if err := a.mountWithin(ctx, path); err == nil || ctx.Err() != nil {
		return err
	}
	a.mu.Lock()
	a.paths++
	next := filepath.Join(a.stateDir, "mount", strconv.Itoa(a.paths))
	a.mu.Unlock()
	if err := os.MkdirAll(next, 0o755); err != nil {
		return err
	}
	return a.attempt(ctx, next)
}

func (a *Attachment) mountWithin(ctx context.Context, dir string) error {
	deadline := a.clk.Now().Add(retryWindow)
	delay := retryFirst
	for {
		err := a.attempt(ctx, dir)
		if err == nil || ctx.Err() != nil || !a.clk.Now().Before(deadline) {
			return err
		}
		if err := clock.Wait(ctx, a.clk, delay); err != nil {
			return err
		}
		delay = min(2*delay, retryMax)
	}
}

// attempt mounts at dir and leaves nothing mounted when it fails.
func (a *Attachment) attempt(ctx context.Context, dir string) error {
	err := a.mountAt(ctx, dir)
	if err != nil {
		a.mu.Lock()
		_ = a.unmountLocked(ctx)
		a.mu.Unlock()
	}
	return err
}
