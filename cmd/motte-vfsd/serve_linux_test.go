//go:build linux

package main

import (
	"context"
	"errors"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func TestAServeRetriesAnUnmountThatTheMountRefuses(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		var calls atomic.Int32
		down := make(chan struct{})
		unmount := func() error {
			if calls.Add(1) < 3 {
				return syscall.EBUSY
			}
			close(down)
			return nil
		}
		done := make(chan error, 1)
		go func() {
			done <- serve(ctx, unmount, func() error { <-down; return nil }, true)
		}()
		cancel()
		if err := <-done; err != nil || calls.Load() != 3 {
			t.Fatalf("serve returned %v after %d unmounts, want nil after 3", err, calls.Load())
		}
	})
}

// Catches a failed start that waits without a limit for the server of its mount.
func TestTheUnmountOfAFailedStartHasALimit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		held := make(chan struct{})
		if err := unmountWithin(time.Minute, func() error { <-held; return nil }); err == nil {
			t.Fatal("a server that runs on is no error")
		}
		close(held)
		if err := unmountWithin(time.Minute, func() error { return syscall.EPERM }); !errors.Is(err, syscall.EPERM) {
			t.Fatalf("a mount that stays: %v", err)
		}
	})
}

func TestAServeReturnsTheErrorOfAServerThatEnded(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		boom := errors.New("connection ended")
		var calls atomic.Int32
		err := serve(t.Context(), func() error { calls.Add(1); return syscall.EBUSY }, func() error { return boom }, true)
		if !errors.Is(err, boom) || calls.Load() != 0 {
			t.Fatalf("serve returned %v after %d unmounts, want the error of the server and no unmount", err, calls.Load())
		}
	})
}

func TestAServeOfTheDefaultMountTriesOneUnmount(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		var calls atomic.Int32
		tried := make(chan struct{})
		unmount := func() error {
			calls.Add(1)
			close(tried)
			return syscall.EBUSY
		}
		done := make(chan error, 1)
		go func() {
			done <- serve(ctx, unmount, func() error { <-tried; return nil }, false)
		}()
		cancel()
		if err := <-done; err != nil || calls.Load() != 1 {
			t.Fatalf("serve returned %v after %d unmounts, want nil after 1", err, calls.Load())
		}
	})
}

func TestAServeReturnsOnlyAfterTheUnmountOfACancelEnded(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		boom := errors.New("connection ended")
		var calls atomic.Int32
		entered, release := make(chan struct{}), make(chan struct{})
		unmount := func() error {
			calls.Add(1)
			close(entered)
			<-release
			return nil
		}
		done := make(chan error, 1)
		go func() {
			done <- serve(ctx, unmount, func() error { <-entered; return boom }, true)
		}()
		cancel()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("serve returned while the unmount was still running")
		default:
		}
		close(release)
		if err := <-done; !errors.Is(err, boom) || calls.Load() != 1 {
			t.Fatalf("serve returned %v after %d unmounts, want the server error after 1", err, calls.Load())
		}
	})
}
