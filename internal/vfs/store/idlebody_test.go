package store

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"
)

type failing struct {
	err    error
	closes int
}

func (f *failing) Read([]byte) (int, error) { return 0, f.err }
func (f *failing) Close() error             { f.closes++; return nil }

// The real transport cannot show that a failed read cancels its request before Close, that a caller that is already
// cancelled wins over a stall cause, or that the body closes once.
func TestAnEndedBodyCancelsItsRequestKeepsTheCallerErrorAndClosesOnce(t *testing.T) {
	t.Parallel()
	for _, err := range []error{io.EOF, io.ErrUnexpectedEOF} {
		ctx, cancel := context.WithCancelCause(t.Context())
		rc := &failing{err: err}
		b := newIdleBody(rc, t.Context(), ctx, cancel)
		if _, got := b.Read(make([]byte, 1)); got != err || ctx.Err() == nil {
			t.Fatalf("Read gave %v, request canceled %v; want %v and canceled", got, ctx.Err() != nil, err)
		}
		if _, got := b.Read(make([]byte, 1)); got != err {
			t.Fatalf("a read after %v gave %v", err, got)
		}
		if b.Close(); b.Close() != nil || rc.closes != 1 {
			t.Fatalf("the underlying body closed %d times, want 1", rc.closes)
		}
		if _, got := b.Read(make([]byte, 1)); got != err {
			t.Fatalf("a read after Close gave %v", got)
		}
	}
	parent, cancelParent := context.WithCancel(t.Context())
	ctx, cancel := context.WithCancelCause(parent)
	b := newIdleBody(&failing{err: context.Canceled}, parent, ctx, cancel)
	cancel(ErrBlobStalled)
	cancelParent()
	if _, got := b.Read(make([]byte, 1)); got != context.Canceled {
		t.Fatalf("a caller that cancelled got %v, want its own error", got)
	}
}

type late struct{}

func (late) Read(p []byte) (int, error) {
	time.Sleep(streamIdle + time.Second) //lint:allow wallclock this runs in the synctest bubble of the test that uses it
	return 1, nil
}
func (late) Close() error { return nil }

func TestAReadThatReturnsBytesAfterTheTimerFiredEndsTheBody(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancelCause(t.Context())
		b := newIdleBody(late{}, t.Context(), ctx, cancel)
		if n, err := b.Read(make([]byte, 1)); n != 1 || err != nil {
			t.Fatalf("the read that the timer overtook gave %d, %v; want its byte", n, err)
		}
		if _, err := b.Read(make([]byte, 1)); !errors.Is(err, ErrBlobStalled) {
			t.Fatalf("the next read gave %v, want ErrBlobStalled", err)
		}
	})
}
