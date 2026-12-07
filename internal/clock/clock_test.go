package clock

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/coder/quartz"
)

func TestWithTimeoutEndsOnItsClock(t *testing.T) {
	t.Parallel()
	mock := quartz.NewMock(t)
	ctx, cancel := WithTimeout(context.Background(), mock, time.Second)
	defer cancel()
	if ctx.Err() != nil {
		t.Fatalf("before the deadline: %v", ctx.Err())
	}
	mock.Advance(time.Second).MustWait(context.Background())
	<-ctx.Done()
	if ctx.Err() != context.DeadlineExceeded {
		t.Errorf("after the deadline: %v", ctx.Err())
	}
	parent, stop := context.WithCancel(context.Background())
	ctx, cancel = WithTimeout(parent, mock, time.Second)
	defer cancel()
	stop()
	<-ctx.Done()
	mock.Advance(time.Second).MustWait(context.Background())
	if ctx.Err() != context.Canceled {
		t.Errorf("a canceled parent: %v", ctx.Err())
	}
}

func TestWithTimeoutAgreesWithItselfWhenACancelRacesTheDeadline(t *testing.T) {
	t.Parallel()
	mock := quartz.NewMock(t)
	for i := range 2000 {
		parent, stopParent := context.WithCancel(context.Background())
		ctx, cancel := WithTimeout(parent, mock, time.Second)
		child, stopChild := context.WithCancel(ctx)
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() {
			<-start
			mock.Advance(time.Second).MustWait(context.Background())
		})
		wg.Go(func() {
			<-start
			if i%2 == 0 {
				cancel()
			} else {
				stopParent()
			}
		})
		close(start)
		wg.Wait()
		<-child.Done()
		for name, c := range map[string]context.Context{"timeout": ctx, "child": child} {
			if (c.Err() == context.DeadlineExceeded) != (context.Cause(c) == context.DeadlineExceeded) {
				t.Fatalf("run %d, %s: Err %v, Cause %v", i, name, c.Err(), context.Cause(c))
			}
		}
		if child.Err() != ctx.Err() {
			t.Fatalf("run %d: child Err %v, Err %v", i, child.Err(), ctx.Err())
		}
		stopChild()
		cancel()
		stopParent()
	}
}

func TestWithTimeoutReportsTheEarlierDeadline(t *testing.T) {
	t.Parallel()
	mock := quartz.NewMock(t)
	before := time.Now()
	ctx, cancel := WithTimeout(context.Background(), mock, time.Hour)
	defer cancel()
	if at, ok := ctx.Deadline(); !ok || at.Before(before.Add(time.Hour)) || at.After(time.Now().Add(time.Hour)) {
		t.Errorf("deadline %v %v, want an hour from now", at, ok)
	}
	early := time.Now().Add(time.Minute)
	parent, stop := context.WithDeadline(context.Background(), early)
	defer stop()
	ctx, cancel = WithTimeout(parent, mock, time.Hour)
	defer cancel()
	if at, _ := ctx.Deadline(); !at.Equal(early) {
		t.Errorf("deadline %v, want the deadline of the parent %v", at, early)
	}
}
