//go:build darwin

package main

import (
	"context"
	"os"
	"time"

	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

const (
	detachTimeout = time.Minute
	retryEvery    = 5 * time.Second
)

// retryOn sends on retry for each signal and each tick until stop closes.
func retryOn(sigs <-chan os.Signal, retry chan<- struct{}, stop <-chan struct{}) {
	tick := clock.Real().NewTicker(retryEvery)
	defer tick.Stop()
	for {
		select {
		case <-sigs:
		case <-tick.C:
		case <-stop:
			return
		}
		select {
		case retry <- struct{}{}:
		case <-stop:
			return
		}
	}
}

// detachUntilDone calls Detach, each try bounded by detachTimeout, until it succeeds. A failed Detach keeps the
// attachment served, so the process stays until a receive on retry starts the next attempt. It returns early only when
// ctx ends.
func detachUntilDone(ctx context.Context, att transport.Attachment, retry <-chan struct{}) error {
	for {
		dctx, stop := context.WithTimeout(ctx, detachTimeout)
		err := att.Detach(dctx)
		stop()
		if err == nil {
			return nil
		}
		logger.Error("detach failed; the volume stays served", "error", err.Error())
		select {
		case <-retry:
		case <-ctx.Done():
			return err
		}
	}
}
