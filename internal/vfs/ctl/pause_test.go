package ctl_test

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/vfs/ctl"
)

func serveOn(t *testing.T, id string, l net.Listener) *ctl.Server {
	t.Helper()
	return serveWith(t, &ctl.Server{ID: id}, l)
}

func serveWith(t *testing.T, srv *ctl.Server, l net.Listener) *ctl.Server {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { _ = srv.Serve(ctx, l); close(done) }()
	t.Cleanup(func() { stop(); <-done })
	return srv
}

type peer struct {
	net.Conn
	rd *bufio.Reader
}

func dial(t *testing.T, path string) peer {
	t.Helper()
	c, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return peer{c, bufio.NewReader(c)}
}

func (p peer) who() (string, error) {
	_ = p.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := p.Write([]byte(`{"op":"whoami"}` + "\n")); err != nil {
		return "", err
	}
	line, err := p.rd.ReadBytes('\n')
	var a struct{ Workspace string }
	if err == nil {
		err = json.Unmarshal(line, &a)
	}
	return a.Workspace, err
}

func listenAt(t *testing.T) (*net.UnixListener, string) {
	t.Helper()
	dir, err := os.MkdirTemp("", "ps")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(dir, "s"), Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l, filepath.Join(dir, "s")
}

func TestAPooledClientThatWasIdleAcrossATakeoverReachesTheNewServerOnTheSameListener(t *testing.T) {
	t.Parallel()
	l, path := listenAt(t)
	old := serveOn(t, "old", l)
	pooled := dial(t, path)
	if w, err := pooled.who(); err != nil || w != "old" {
		t.Fatalf("the first answer is %q, %v, want old", w, err)
	}
	f, err := l.File()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	nl, err := net.FileListener(f)
	if err != nil {
		t.Fatal(err)
	}
	pauseAndWait(t, old)
	queued := dial(t, path)
	serveOn(t, "new", nl)
	if _, err := pooled.who(); err == nil {
		t.Fatal("the idle connection to the old server still answers, want it closed")
	}
	if w, err := queued.who(); err != nil || w != "new" {
		t.Fatalf("the connection made while the old server paused got %q, %v, want new", w, err)
	}
	if w, err := dial(t, path).who(); err != nil || w != "new" {
		t.Fatalf("a retry on a new connection got %q, %v, want new", w, err)
	}
}

type gated struct {
	*net.UnixListener
	gate chan struct{}
}

func (g gated) Accept() (net.Conn, error) { <-g.gate; return g.UnixListener.Accept() }

func TestAServerThatWasPausedAndResumedBeforeItsAcceptSawTheDeadlineAcceptsAgain(t *testing.T) {
	t.Parallel()
	l, path := listenAt(t)
	g := gated{l, make(chan struct{})}
	srv := serveOn(t, "old", g)
	waitRegistered(t, srv)
	srv.Pause()
	srv.Resume()
	close(g.gate)
	if w, err := dial(t, path).who(); err != nil || w != "old" {
		t.Fatalf("after Pause and Resume the server answered %q, %v, want old", w, err)
	}
}

func waitRegistered(t *testing.T, srv *ctl.Server) {
	t.Helper()
	for !srv.Registered() {
		runtime.Gosched()
	}
}

func pauseAndWait(t *testing.T, srv *ctl.Server) {
	t.Helper()
	srv.Pause()
	if err := srv.Park(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestAServerThatIsPausedWhenItStartsOrPausedAgainNeverAcceptsWhileTheNewServerDoes(t *testing.T) {
	t.Parallel()
	l, path := listenAt(t)
	srv := &ctl.Server{ID: "old"}
	srv.SetHooks(func() { t.Error("a paused server accepted a connection") }, nil)
	srv.Pause()
	serveWith(t, srv, l)
	waitRegistered(t, srv)
	srv.Resume()
	pauseAndWait(t, srv)
	f, err := l.File()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	nl, err := net.FileListener(f)
	if err != nil {
		t.Fatal(err)
	}
	serveOn(t, "new", nl)
	for range 20 {
		if w, err := dial(t, path).who(); err != nil || w != "new" {
			t.Fatalf("the answer is %q, %v, want new", w, err)
		}
	}
}

type counting struct {
	ctl.Workspace
	n atomic.Int32
}

func (w *counting) Stats() ctl.Stats { w.n.Add(1); return ctl.Stats{} }

func closedWithoutAnswer(t *testing.T, c peer, w *counting) {
	t.Helper()
	if b, err := c.rd.ReadByte(); err == nil {
		t.Fatalf("the connection answered %q, want it closed without an answer", b)
	}
	if n := w.n.Load(); n != 0 {
		t.Fatalf("the paused server executed %d requests, want 0", n)
	}
}

func TestARequestThatWasReadBeforeThePauseButNotStartedIsNotExecuted(t *testing.T) {
	t.Parallel()
	l, path := listenAt(t)
	read, release := make(chan struct{}), make(chan struct{})
	w := &counting{}
	srv := &ctl.Server{ID: "old", Workspace: w}
	srv.SetHooks(nil, func() { read <- struct{}{}; <-release })
	serveWith(t, srv, l)
	open := sync.OnceFunc(func() { close(release) })
	t.Cleanup(open)
	c := dial(t, path)
	if _, err := c.Write([]byte(`{"op":"stats"}` + "\n")); err != nil {
		t.Fatal(err)
	}
	<-read
	srv.Pause()
	open()
	closedWithoutAnswer(t, c, w)
}

func TestDrainWaitsForAConnectionThatTheLoopWasRegisteringAndThatThenExecutesNothing(t *testing.T) {
	t.Parallel()
	l, path := listenAt(t)
	accepted, release := make(chan struct{}), make(chan struct{})
	w := &counting{}
	srv := &ctl.Server{ID: "old", Workspace: w}
	srv.SetHooks(func() { accepted <- struct{}{}; <-release }, nil)
	serveWith(t, srv, l)
	open := sync.OnceFunc(func() { close(release) })
	t.Cleanup(open)
	c := dial(t, path)
	if _, err := c.Write([]byte(`{"op":"stats"}` + "\n")); err != nil {
		t.Fatal(err)
	}
	<-accepted
	srv.Pause()
	drained := make(chan struct{})
	go func() { srv.Drain(t.Context()); close(drained) }()
	for srv.DrainWaits() == 0 {
		select {
		case <-drained:
			t.Fatal("Drain returned without waiting")
		default:
			runtime.Gosched()
		}
	}
	select {
	case <-drained:
		t.Fatal("Drain returned while the loop was still registering an accepted connection")
	default:
	}
	open()
	<-drained
	closedWithoutAnswer(t, c, w)
}

type slow struct {
	ctl.Workspace
	started, gate chan struct{}
}

func (w slow) Stats() ctl.Stats { close(w.started); <-w.gate; return ctl.Stats{} }

func TestDrainWaitsForTheAnswerThatAPausedServerOwes(t *testing.T) {
	t.Parallel()
	l, path := listenAt(t)
	w := slow{started: make(chan struct{}), gate: make(chan struct{})}
	srv := &ctl.Server{ID: "old", Workspace: w}
	serveWith(t, srv, l)
	openGate := sync.OnceFunc(func() { close(w.gate) })
	t.Cleanup(openGate)
	c := dial(t, path)
	if _, err := c.Write([]byte(`{"op":"stats"}` + "\n")); err != nil {
		t.Fatal(err)
	}
	<-w.started
	pauseAndWait(t, srv)
	drained := make(chan struct{})
	go func() { srv.Drain(t.Context()); close(drained) }()
	for srv.DrainWaits() == 0 {
		select {
		case <-drained:
			t.Fatal("Drain returned without waiting")
		default:
			runtime.Gosched()
		}
	}
	select {
	case <-drained:
		t.Fatal("Drain returned before the owed answer")
	default:
	}
	openGate()
	if line, err := c.rd.ReadBytes('\n'); err != nil || len(line) == 0 {
		t.Fatalf("the owed answer after the pause is %q, %v", line, err)
	}
	<-drained
	if _, err := c.rd.ReadByte(); err != io.EOF {
		t.Fatalf("after the owed answer the connection gave %v, want it closed", err)
	}
}

func TestAPauseThatRunsOutOfItsContextLeavesConnectionsThatResumeRestores(t *testing.T) {
	t.Parallel()
	l, path := listenAt(t)
	srv := serveOn(t, "old", l)
	c := dial(t, path)
	if w, err := c.who(); err != nil || w != "old" {
		t.Fatalf("the first answer is %q, %v", w, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := srv.PauseContext(ctx); err == nil {
		t.Fatal("a pause with an ended context swept every connection")
	}
	srv.Resume()
	if w, err := c.who(); err != nil || w != "old" {
		t.Fatalf("after Resume the connection answered %q, %v", w, err)
	}
}

func TestAServerThatTookTheInstanceOfItsPredecessorReportsIt(t *testing.T) {
	t.Parallel()
	l, path := listenAt(t)
	srv := &ctl.Server{ID: "w"}
	if drawn := (&ctl.Server{}); drawn.Instance() == "" || drawn.SetInstance("0123456789abcdef0123456789abcdef") {
		t.Fatal("a server that drew its instance took another one")
	}
	if !srv.SetInstance("0123456789abcdef0123456789abcdef") {
		t.Fatal("a server with no instance refused one")
	}
	serveWith(t, srv, l)
	c := dial(t, path)
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	_, _ = c.Write([]byte(`{"op":"whoami"}` + "\n"))
	line, err := c.rd.ReadBytes('\n')
	var a struct{ Instance string }
	if err != nil || json.Unmarshal(line, &a) != nil || a.Instance != "0123456789abcdef0123456789abcdef" {
		t.Fatalf("whoami answered %q, %v", line, err)
	}
}
