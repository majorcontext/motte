package ctl

import (
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

type survivingConn struct{ net.Conn }

func (c survivingConn) SetReadDeadline(deadline time.Time) error {
	if deadline.Equal(past) {
		return nil
	}
	return c.Conn.SetReadDeadline(deadline)
}

func TestResumeRetainsTheDeadlineOfAnIncompleteLine(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		s, l := boundedServer(t)
		server, c := net.Pipe()
		defer c.Close()
		l.pending <- survivingConn{server}
		if _, err := io.WriteString(c, "{"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		s.Pause()
		s.Resume()
		time.Sleep(30 * time.Second)
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := c.Read(make([]byte, 1)); err != io.EOF {
			t.Fatalf("read after incomplete deadline = %v, want EOF", err)
		}
	})
}

type retryDeadlineListener struct{ retryListener }

func (l retryDeadlineListener) SetDeadline(time.Time) error { return nil }

func TestPauseParksDuringAcceptBackoffAndResumeRetries(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		l := retryDeadlineListener{retryListener{&queuedListener{closed: make(chan struct{})}, make(chan time.Time, 16)}}
		s := &Server{}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- s.Serve(ctx, l) }()
		synctest.Wait()
		<-l.failures
		s.Pause()
		if err := s.Park(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		select {
		case <-l.failures:
			t.Fatal("paused listener retried Accept")
		default:
		}
		s.Resume()
		<-l.failures
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
