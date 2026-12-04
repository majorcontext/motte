package store_test

import (
	"context"
	"errors"
	"testing"
)

func TestWithRepoLockReturnsTheContextErrorWhenTheLockStaysHeld(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	held, release := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- w.svc.WithRepoLock(t.Context(), repo, func() error {
			close(held)
			<-release
			return nil
		})
	}()
	<-held
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ran := false
	err := w.svc.WithRepoLock(ctx, repo, func() error { ran = true; return nil })
	close(release)
	if !errors.Is(err, context.Canceled) || ran {
		t.Fatalf("err = %v, ran = %v, want context.Canceled and false", err, ran)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
