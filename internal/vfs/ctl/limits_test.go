package ctl

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type queuedListener struct {
	pending  chan net.Conn
	closed   chan struct{}
	once     sync.Once
	accepted atomic.Int32
}

func (l *queuedListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.pending:
		l.accepted.Add(1)
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}
func (l *queuedListener) Close() error   { l.once.Do(func() { close(l.closed) }); return nil }
func (l *queuedListener) Addr() net.Addr { return &net.UnixAddr{Name: "control", Net: "unix"} }

func boundedServer(t *testing.T) (*Server, *queuedListener) {
	t.Helper()
	l := &queuedListener{pending: make(chan net.Conn, 128), closed: make(chan struct{})}
	s := &Server{ID: "workspace"}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx, l) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return s, l
}

func queuedPeer(t *testing.T, l *queuedListener) net.Conn {
	t.Helper()
	c, peer := net.Pipe()
	l.pending <- c
	t.Cleanup(func() { _ = c.Close(); _ = peer.Close() })
	return peer
}

func TestSocketStopsAcceptingAtItsConnectionLimit(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, l := boundedServer(t)
		peers := make([]net.Conn, 65)
		for i := range peers {
			peers[i] = queuedPeer(t, l)
		}
		synctest.Wait()
		if n := l.accepted.Load(); n != 64 {
			t.Fatalf("accepted %d connections, want 64", n)
		}
		_ = peers[0].Close()
		synctest.Wait()
		if n := l.accepted.Load(); n != 65 {
			t.Fatalf("accepted after release = %d, want 65", n)
		}
	})
}

func TestIncompleteLineExpiresButIdleConnectionsDoNot(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, l := boundedServer(t)
		c := queuedPeer(t, l)
		time.Sleep(time.Minute)
		if _, err := io.WriteString(c, "{"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(29 * time.Second)
		if _, err := io.WriteString(c, " "); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		_ = c.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := c.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
			t.Fatalf("unfinished line read = %v, want EOF", err)
		}
	})
}

func TestCompletedLineClearsItsDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		_, l := boundedServer(t)
		c := queuedPeer(t, l)
		r := bufio.NewReader(c)
		for range 2 {
			if _, err := io.WriteString(c, "{\"op\":\"whoami\"}\n"); err != nil {
				t.Fatal(err)
			}
			if _, err := r.ReadString('\n'); err != nil {
				t.Fatal(err)
			}
			time.Sleep(time.Minute)
		}
	})
}

type temporaryAcceptError struct{}

func (temporaryAcceptError) Error() string   { return "temporary accept error" }
func (temporaryAcceptError) Temporary() bool { return true }

type retryListener struct {
	*queuedListener
	failures chan time.Time
}

func (l retryListener) Accept() (net.Conn, error) {
	l.failures <- time.Now()
	return nil, temporaryAcceptError{}
}

func TestTemporaryAcceptErrorsBackOffAndShutdownInterruptsTheWait(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		l := retryListener{&queuedListener{closed: make(chan struct{})}, make(chan time.Time, 16)}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- (&Server{}).Serve(ctx, l) }()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("Serve ended on temporary error: %v", err)
		default:
		}
		last := <-l.failures
		for _, delay := range []time.Duration{5 * time.Millisecond, 10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond, 80 * time.Millisecond, 160 * time.Millisecond, 320 * time.Millisecond, 640 * time.Millisecond, time.Second, time.Second} {
			time.Sleep(delay)
			synctest.Wait()
			now := <-l.failures
			if got := now.Sub(last); got != delay {
				t.Fatalf("retry delay = %v, want %v", got, delay)
			}
			last = now
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
