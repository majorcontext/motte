package store

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestAWaitingHistoryBuildEndsWithItsCallerAndHoldsNoMemory(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		l := DefaultHistoryLimits
		l.Jobs, l.Queue = 1, 1
		b := newHistoryBuilds(l)
		leave, err := b.queue(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer leave()
		ctx, cancel := context.WithCancel(t.Context())
		waited := make(chan error, 1)
		go func() { _, err := b.queue(ctx); waited <- err }()
		synctest.Wait()
		if _, err := b.queue(t.Context()); !errors.Is(err, ErrHistoryBusy) {
			t.Fatalf("a build past the queue got %v, want busy at once", err)
		}
		if !b.mem.TryAcquire(l.Budget - l.ReadBytes) {
			t.Fatal("a waiting build holds memory")
		}
		b.mem.Release(l.Budget - l.ReadBytes)
		cancel()
		if err := <-waited; !errors.Is(err, context.Canceled) || b.waiting.Load() != 0 {
			t.Fatalf("a waiting build whose caller left got %v with %d waiting", err, b.waiting.Load())
		}
		start := time.Now()
		if _, err := b.queue(t.Context()); !errors.Is(err, ErrHistoryBusy) || time.Since(start) != l.QueueWait {
			t.Fatalf("a build that waited %v got %v, want busy after %v", time.Since(start), err, l.QueueWait)
		}
	})
}

func TestAHistoryBuildGetsItsWholeDeadlineAfterItWaitedForASlot(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		l := DefaultHistoryLimits
		l.Jobs = 1
		b := newHistoryBuilds(l)
		_, leave, err := b.admit(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := b.admit(t.Context()); !errors.Is(err, ErrHistoryBusy) {
			t.Fatalf("a build that waited %v for a slot got %v, want busy", l.QueueWait, err)
		}
		admitted := make(chan context.Context, 1)
		go func() {
			ctx, _, err := b.admit(t.Context())
			if err != nil {
				t.Error(err)
			}
			admitted <- ctx
		}()
		time.Sleep(l.QueueWait - time.Second)
		leave()
		ctx := <-admitted
		if dl, _ := ctx.Deadline(); dl.Sub(time.Now()) != l.Deadline {
			t.Errorf("a build admitted after %v of waiting has %v left, want %v", l.QueueWait-time.Second, dl.Sub(time.Now()), l.Deadline)
		}
	})
}
