package workers

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestDrainReturnsOnlyAfterEveryWorkerReturned(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := New(context.Background())
		var exited atomic.Int32
		for _, name := range []string{"a", "b", "c"} {
			if err := g.Go(name, func(ctx context.Context) {
				<-ctx.Done()
				time.Sleep(time.Second)
				exited.Add(1)
			}); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if err := g.Drain(context.Background()); err != nil {
			t.Fatal(err)
		}
		if exited.Load() != 3 || len(g.Running()) != 0 {
			t.Fatalf("exited %d, running %v", exited.Load(), g.Running())
		}
	})
}

func TestGoRefusedAfterDrain(t *testing.T) {
	t.Parallel()
	g := New(context.Background())
	if err := g.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := g.Go("late", func(context.Context) { t.Error("ran") }); !errors.Is(err, ErrDraining) {
		t.Fatalf("got %v", err)
	}
}

func TestDrainNamesAStuckWorker(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := New(context.Background())
		release := make(chan struct{})
		_ = g.Go("stuck", func(context.Context) { <-release })
		_ = g.Go("fine", func(ctx context.Context) { <-ctx.Done() })
		synctest.Wait()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		err := g.Drain(ctx)
		if !errors.Is(err, context.DeadlineExceeded) || err.Error() != "workers: drain gave up with [stuck] running: context deadline exceeded" {
			t.Fatalf("got %v", err)
		}
		close(release)
		synctest.Wait()
		if len(g.Running()) != 0 {
			t.Fatalf("running %v", g.Running())
		}
	})
}

func TestParentCancelStopsWorkers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		parent, stop := context.WithCancel(context.Background())
		g := New(parent)
		_ = g.Go("w", func(ctx context.Context) { <-ctx.Done() })
		synctest.Wait()
		stop()
		synctest.Wait()
		if len(g.Running()) != 0 {
			t.Fatalf("running %v", g.Running())
		}
	})
}

func TestGoRacingDrainEitherRunsAndJoinsOrIsRefused(t *testing.T) {
	t.Parallel()
	for range 50 {
		g := New(context.Background())
		var ran, started atomic.Int32
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range 20 {
				if g.Go("w", func(context.Context) { ran.Add(1) }) == nil {
					started.Add(1)
				}
			}
		}()
		if err := g.Drain(context.Background()); err != nil {
			t.Fatal(err)
		}
		<-done
		if ran.Load() != started.Load() || len(g.Running()) != 0 {
			t.Fatalf("ran %d of %d started, running %v", ran.Load(), started.Load(), g.Running())
		}
	}
}
