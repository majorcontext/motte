package ctl_test

import (
	"errors"
	"net"
	"os"
	"runtime"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/vfs/ctl"
)

// inFlight holds its second accept between the check of the deadline and the accept of the kernel, which is where the
// scheduler can stop the accept loop while Pause sets the deadline. The held accept then takes what is queued.
type inFlight struct {
	*net.UnixListener
	calls      int
	held, gate chan struct{}
}

func (l *inFlight) Accept() (net.Conn, error) {
	if l.calls++; l.calls != 2 {
		return l.UnixListener.Accept()
	}
	close(l.held)
	<-l.gate
	rc, err := l.SyscallConn()
	if err != nil {
		return nil, err
	}
	var c net.Conn
	if cerr := rc.Control(func(fd uintptr) {
		var n int
		if n, _, err = syscall.Accept(int(fd)); err == nil {
			f := os.NewFile(uintptr(n), "accepted")
			defer f.Close()
			c, err = net.FileConn(f)
		}
	}); cerr != nil {
		return nil, cerr
	}
	if errors.Is(err, syscall.EAGAIN) {
		return l.UnixListener.Accept()
	}
	return c, err
}

func TestAPauseResetsAClientAtMostOnceWhileAnAcceptIsInFlight(t *testing.T) {
	t.Parallel()
	ul, path := listenAt(t)
	l := &inFlight{UnixListener: ul, held: make(chan struct{}), gate: make(chan struct{})}
	old := serveOn(t, "old", l)
	open := sync.OnceFunc(func() { close(l.gate) })
	t.Cleanup(open)
	first := dial(t, path)
	<-l.held
	old.Pause()
	reset := make(chan error, 1)
	go func() { _, err := first.who(); reset <- err }()
	for old.CloseWaits() == 0 {
		select {
		case err := <-reset:
			retry := dial(t, path)
			if _, werr := retry.Write([]byte(`{"op":"whoami"}` + "\n")); werr != nil {
				t.Fatal(werr)
			}
			open()
			_, rerr := retry.rd.ReadByte()
			t.Fatalf("the client got %v, and its retry %v", err, rerr)
		default:
			runtime.Gosched()
		}
	}
	taken := dial(t, path)
	if _, err := taken.Write([]byte(`{"op":"whoami"}` + "\n")); err != nil {
		t.Fatal(err)
	}
	open()
	if err := <-reset; err == nil {
		t.Fatal("the paused server answered a request")
	}
	if _, err := taken.rd.ReadByte(); err == nil {
		t.Fatal("the paused server answered a request of the connection that it accepted last")
	}
	f, err := ul.File()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	nl, err := net.FileListener(f)
	if err != nil {
		t.Fatal(err)
	}
	retries := []peer{dial(t, path), dial(t, path)}
	serveOn(t, "new", nl)
	for _, c := range retries {
		if w, err := c.who(); err != nil || w != "new" {
			t.Fatalf("a retry got %q, %v, want new", w, err)
		}
	}
}

func TestAPauseClosesConnectionsWhenTheListenerTakesNoDeadline(t *testing.T) {
	t.Parallel()
	ul, path := listenAt(t)
	srv := serveOn(t, "old", struct{ net.Listener }{ul})
	c := dial(t, path)
	if w, err := c.who(); err != nil || w != "old" {
		t.Fatalf("the first answer is %q, %v", w, err)
	}
	srv.Pause()
	if _, err := c.who(); err == nil {
		t.Fatal("the paused server answered a request")
	}
}

type refusesOnce struct {
	*net.UnixListener
	refused bool
}

func (l *refusesOnce) SetDeadline(at time.Time) error {
	if !l.refused {
		l.refused = true
		return errors.New("no deadline")
	}
	return l.UnixListener.SetDeadline(at)
}

func TestAPauseThatCannotStopTheListenerClosesConnectionsAndTheNextPauseStopsIt(t *testing.T) {
	t.Parallel()
	ul, path := listenAt(t)
	srv := &ctl.Server{ID: "old"}
	srv.Pause()
	serveWith(t, srv, &refusesOnce{UnixListener: ul})
	if _, err := dial(t, path).who(); err == nil {
		t.Fatal("the paused server answered a request")
	}
	srv.Resume()
	if w, err := dial(t, path).who(); err != nil || w != "old" {
		t.Fatalf("the resumed server answered %q, %v", w, err)
	}
	srv.Pause()
	if err := srv.Park(t.Context()); err != nil {
		t.Fatal(err)
	}
}
