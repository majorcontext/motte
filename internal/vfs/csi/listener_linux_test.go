//go:build linux && (amd64 || arm64)

package csi

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"go.majorcontext.com/motte/internal/vfs/lower"
)

type endpoints struct {
	p1, p2  *NodePlugin
	sock    string
	handoff string
	served1 chan error
	mu      sync.Mutex
	onStep  func(string)
	ctx2    context.Context
	cancel2 context.CancelFunc
}

func servePlugin(t *testing.T, p *NodePlugin, name, sock string) chan error {
	t.Helper()
	p.DriverName, p.SweepCache = name, func(string) {}
	done := make(chan error, 1)
	go func() { done <- p.Serve(t.Context(), sock) }()
	return done
}

func nameOn(ctx context.Context, conn *grpc.ClientConn) (string, error) {
	r, err := csi.NewIdentityClient(conn).GetPluginInfo(ctx, &csi.GetPluginInfoRequest{}, grpc.WaitForReady(true))
	if err != nil {
		return "", err
	}
	return r.Name, nil
}

func clientTo(t *testing.T, sock string, pre net.Conn) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///csi", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			if c := pre; c != nil {
				pre = nil
				return c, nil
			}
			var d net.Dialer
			return d.DialContext(ctx, "unix", sock)
		}))
	must(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func newEndpoints(t *testing.T) *endpoints {
	t.Helper()
	e := &endpoints{}
	e.p1, _ = groupPlugin(t)
	e.p2, _ = groupPlugin(t)
	dir, err := os.MkdirTemp("", "ep")
	must(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	e.sock, e.handoff = filepath.Join(dir, "csi.sock"), filepath.Join(dir, "g.sock")
	e.served1 = servePlugin(t, e.p1, "old", e.sock)
	if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "old" || err != nil {
		t.Fatalf("the old process answers %q, %v", n, err)
	}
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: e.handoff, Net: "unixpacket"})
	must(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	srv := e.p1.TakeoverServer(nil)
	srv.OnStep = func(s string) {
		e.mu.Lock()
		f := e.onStep
		e.mu.Unlock()
		if f != nil {
			f(s)
		}
	}
	go func() { _ = srv.Serve(t.Context(), ln) }()
	e.ctx2, e.cancel2 = context.WithCancel(t.Context())
	return e
}

func (e *endpoints) step(f func(string)) {
	e.mu.Lock()
	e.onStep = f
	e.mu.Unlock()
}

func (l *parkListener) isParked() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.parked
}

func (p *NodePlugin) hasPassed() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.passed != nil
}

func (e *endpoints) request(path string) (bool, error) {
	inner := e.p2.NewRebuilder().(*planRebuilder)
	inner.bindOf = func(string, string) error { return nil }
	return e.p2.RequestTakeover(e.ctx2, path, e.sock, inner)
}

func TestAConnectDuringTheParkIsAnsweredOnceByTheNewProcessAndAnOldConnectionReconnectsToIt(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	old := clientTo(t, e.sock, nil)
	if n, err := nameOn(t.Context(), old); n != "old" || err != nil {
		t.Fatalf("before the takeover: %q, %v", n, err)
	}
	queued := make(chan string, 1)
	var parked bool
	e.step(func(s string) {
		if s != "parked" {
			return
		}
		parked = e.p1.ln.isParked()
		c, err := net.Dial("unix", e.sock)
		must(t, err)
		go func() { n, _ := nameOn(t.Context(), clientTo(t, e.sock, c)); queued <- n }()
	})
	taken, err := e.request(e.handoff)
	if !taken || err != nil || !parked {
		t.Fatalf("taken %v, err %v, parked %v", taken, err, parked)
	}
	e.served1Ended(t)
	servePlugin(t, e.p2, "new", e.sock)
	nameOn(t.Context(), old)
	if n, err := nameOn(t.Context(), old); n != "new" || err != nil {
		t.Fatalf("the connection that the old process had accepted reached %q, %v", n, err)
	}
	if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "new" || err != nil {
		t.Fatalf("a new connection reached %q, %v", n, err)
	}
	if n := <-queued; n != "new" {
		t.Fatalf("the connect that waited in the backlog was answered by %q", n)
	}
}

func (e *endpoints) served1Ended(t *testing.T) {
	t.Helper()
	if err := <-e.served1; err != nil {
		t.Fatalf("the old process ended with %v", err)
	}
}

func closeRights(oob []byte) {
	msgs, _ := syscall.ParseSocketControlMessage(oob)
	for i := range msgs {
		fds, _ := syscall.ParseUnixRights(&msgs[i])
		for _, fd := range fds {
			_ = syscall.Close(fd)
		}
	}
}

// relay copies messages and descriptors and replaces the message drop, which makes the peer see a protocol error. It
// closes the descriptors that it received once they are forwarded.
func relay(from, to *net.UnixConn, drop string) {
	buf, oob := make([]byte, 1<<16), make([]byte, 1024)
	for {
		n, on, _, _, err := from.ReadMsgUnix(buf, oob)
		if err != nil {
			_ = to.Close()
			return
		}
		msg := buf[:n]
		if bytes.Equal(msg, []byte(drop)) {
			msg = []byte("BOGUS")
		}
		_, _, err = to.WriteMsgUnix(msg, oob[:on], nil)
		closeRights(oob[:on])
		if err != nil {
			_ = from.Close()
			return
		}
	}
}

// proxyDropping relays the handoff conversation and replaces the message drop. cut closes the connection to the old
// process, so that its next write fails.
func proxyDropping(t *testing.T, target, drop string) (path string, cut func()) {
	t.Helper()
	path = filepath.Join(filepath.Dir(target), "p.sock")
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: path, Net: "unixpacket"})
	must(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	server := make(chan *net.UnixConn, 1)
	go func() {
		c, err := ln.AcceptUnix()
		if err != nil {
			return
		}
		defer c.Close()
		s, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: target, Net: "unixpacket"})
		if err != nil {
			return
		}
		defer s.Close()
		server <- s
		go relay(c, s, drop)
		relay(s, c, "")
	}()
	return path, func() { _ = (<-server).Close() }
}

func TestATakeoverThatFailsBeforeGOLeavesTheOldProcessAcceptingAndTheSocketInPlace(t *testing.T) {
	t.Parallel()
	cases := map[string]func(e *endpoints) string{
		"the adoption fails": func(e *endpoints) string {
			e.p2.Transport.(*groupTransport).adoptErr = context.DeadlineExceeded
			return e.handoff
		},
		"the new process gives up before READY": func(e *endpoints) string {
			e.p2.Transport.(*groupTransport).afterAdopt = e.cancel2
			return e.handoff
		},
		"READY is lost": func(e *endpoints) string { p, _ := proxyDropping(t, e.handoff, "READY"); return p },
		"GO cannot be written after the park": func(e *endpoints) string {
			p, cut := proxyDropping(t, e.handoff, "")
			e.step(func(s string) {
				if s == "parked" {
					cut()
				}
			})
			return p
		},
		"the old process serves no listener": func(e *endpoints) string {
			e.p1.mu.Lock()
			e.p1.ln = nil
			e.p1.mu.Unlock()
			return e.handoff
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newEndpoints(t)
			if taken, err := e.request(setup(e)); taken || err == nil {
				t.Fatalf("a takeover that failed before GO: taken %v, err %v", taken, err)
			}
			if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "old" || err != nil {
				t.Fatalf("after the rollback the socket is answered by %q, %v", n, err)
			}
			if e.p2.hasPassed() || e.p1.ln != nil && e.p1.ln.isParked() {
				t.Fatal("the rollback left a listener passed or parked")
			}
		})
	}
}

func TestAnOldProcessThatNeverReadSERVINGStaysParkedAndAnswersNothing(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	p, _ := proxyDropping(t, e.handoff, "SERVING")
	taken, err := e.request(p)
	if !taken || err != nil {
		t.Fatalf("taken %v, err %v: the new process committed at GO", taken, err)
	}
	e.served1Ended(t)
	servePlugin(t, e.p2, "new", e.sock)
	if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "new" || err != nil {
		t.Fatalf("after a lost SERVING the socket is answered by %q, %v", n, err)
	}
}

func TestAPlanThatPassesAnUnfitListenerRefusesTheTakeoverBeforeAnythingServes(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	sock := filepath.Join(p.StateDir, "csi.sock")
	live, err := net.Listen("unix", sock)
	must(t, err)
	t.Cleanup(func() { _ = live.Close() })
	good := func() *os.File {
		f, err := live.(*net.UnixListener).File()
		must(t, err)
		t.Cleanup(func() { _ = f.Close() })
		return f
	}
	plain, err := os.Open(os.DevNull)
	must(t, err)
	t.Cleanup(func() { _ = plain.Close() })
	item := func(f *os.File, state string) []lower.GroupItem {
		return []lower.GroupItem{{Files: []*os.File{plain}}, {Files: []*os.File{f}, State: []byte(state)}}
	}
	entry := func(kind string, at int, path string) takeoverPlan {
		return takeoverPlan{Listeners: []listenerEntry{{Kind: kind, Item: at, Path: path}}}
	}
	rows := []struct {
		name  string
		sock  string
		plan  takeoverPlan
		items []lower.GroupItem
	}{
		{"another path", sock, entry("csi", 1, "/elsewhere.sock"), item(good(), "")},
		{"another kind", sock, entry("ctl", 1, sock), item(good(), "")},
		{"another item", sock, entry("csi", 0, sock), item(good(), "")},
		{"a state", sock, entry("csi", 1, sock), item(good(), "x")},
		{"no listening socket", sock, entry("csi", 1, sock), item(plain, "")},
		{"a receiver with no socket", "", entry("csi", 1, sock), item(good(), "")},
		{"a receiver that asks and gets none", sock, takeoverPlan{}, item(good(), "")},
		{"two listeners", sock, takeoverPlan{Listeners: []listenerEntry{{"csi", 1, sock}, {"csi", 2, sock}}}, item(good(), "")},
	}
	for _, r := range rows {
		if ln, _, err := p.takeEndpoint(r.sock, r.plan, r.items); err == nil {
			t.Errorf("%s: accepted (%v)", r.name, ln)
		}
	}
	ln, rest, err := p.takeEndpoint(sock, entry("csi", 1, sock), item(good(), ""))
	if err != nil || ln == nil || len(rest) != 1 {
		t.Fatalf("a fit listener: %v, %d items, %v", ln, len(rest), err)
	}
	_ = ln.ln.Close()
}

func TestANewProcessThatStartsWhileTheOldOneServesNeitherUnlinksNorRebindsTheSocket(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	if l, err := e.p2.listenEndpoint(e.sock); err == nil {
		_ = l.Close()
		t.Fatal("a process bound the socket that another process serves")
	}
	if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "old" || err != nil {
		t.Fatalf("the old process lost its socket: %q, %v", n, err)
	}
}

func TestAStartThatFindsTheEndpointGuardHeldLeavesAStaleSocketAloneAndServesAfterTheRelease(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	dir, err := os.MkdirTemp("", "ep")
	must(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "csi.sock")
	stale, err := net.ListenUnix("unix", &net.UnixAddr{Name: sock, Net: "unix"})
	must(t, err)
	stale.SetUnlinkOnClose(false)
	must(t, stale.Close())
	guard, err := lockEndpoint(sock)
	must(t, err)
	done := servePlugin(t, p, "old", sock)
	probe := make(chan string, 1)
	go func() { n, _ := nameOn(t.Context(), clientTo(t, sock, nil)); probe <- n }()
	select {
	case err := <-done:
		if !errors.Is(err, errEndpointBusy) || !exists(sock) {
			t.Fatalf("Serve = %v, socket exists %v", err, exists(sock))
		}
	case n := <-probe:
		t.Fatalf("a start bound while the guard was held: %q", n)
	}
	must(t, guard.Close())
	servePlugin(t, p, "old", sock)
	if n := <-probe; n != "old" {
		t.Fatalf("after the release the socket is answered by %q", n)
	}
}

func TestAPassedListenerServesOnlyAtTheSocketThatTheTakeoverValidated(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	if taken, err := e.request(e.handoff); !taken || err != nil {
		t.Fatalf("taken %v, err %v", taken, err)
	}
	if err := e.p2.Serve(t.Context(), filepath.Join(filepath.Dir(e.sock), "other.sock")); err == nil || !e.p2.hasPassed() {
		t.Fatalf("Serve at another path = %v, passed %v", err, e.p2.hasPassed())
	}
	e.served1Ended(t)
	servePlugin(t, e.p2, "new", e.sock)
	if n, err := nameOn(t.Context(), clientTo(t, e.sock, nil)); n != "new" || err != nil {
		t.Fatalf("%q, %v", n, err)
	}
}

func TestAnEndpointWithAFullBacklogIsNotUnlinkedByAColdStart(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	dir, err := os.MkdirTemp("", "ep")
	must(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "csi.sock")
	fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	must(t, err)
	t.Cleanup(func() { _ = unix.Close(fd) })
	must(t, unix.Bind(fd, &unix.SockaddrUnix{Name: sock}))
	must(t, unix.Listen(fd, 0))
	for range 8 {
		c, err := net.Dial("unix", sock)
		if err != nil {
			break
		}
		t.Cleanup(func() { _ = c.Close() })
	}
	if err := p.Serve(t.Context(), sock); err == nil || !exists(sock) {
		t.Fatalf("Serve = %v, socket exists %v: a start unlinked an endpoint that it could not probe", err, exists(sock))
	}
}

func TestAShutdownRemovesTheSocketOnlyWhileItIsTheFileThatTheProcessBound(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	dir, err := os.MkdirTemp("", "ep")
	must(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "csi.sock")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p.DriverName, p.SweepCache = "old", func(string) {}
	done := make(chan error, 1)
	go func() { done <- p.Serve(ctx, sock) }()
	if n, err := nameOn(ctx, clientTo(t, sock, nil)); n != "old" || err != nil {
		t.Fatalf("%q, %v", n, err)
	}
	must(t, os.Remove(sock))
	successor, err := net.Listen("unix", sock)
	must(t, err)
	t.Cleanup(func() { _ = successor.Close() })
	cancel()
	<-done
	if !exists(sock) {
		t.Fatal("the shutdown removed the socket of a successor")
	}
}

func TestAHandshakeThatNeverStartsIsClosedAtTheBoundSoItCannotHoldTheEndOfTheServer(t *testing.T) {
	t.Parallel()
	p, _ := groupPlugin(t)
	p.connTimeout = 100 * time.Millisecond
	sock := filepath.Join(p.StateDir, "csi.sock")
	servePlugin(t, p, "old", sock)
	if n, err := nameOn(t.Context(), clientTo(t, sock, nil)); n != "old" || err != nil {
		t.Fatalf("%q, %v", n, err)
	}
	idle, err := net.Dial("unix", sock)
	must(t, err)
	t.Cleanup(func() { _ = idle.Close() })
	_, err = io.Copy(io.Discard, idle)
	if err != nil {
		t.Fatal(err)
	}
}

func TestAPassedListenerIsRefusedWhenAnotherFileHoldsTheSocketPath(t *testing.T) {
	t.Parallel()
	e := newEndpoints(t)
	if taken, err := e.request(e.handoff); !taken || err != nil {
		t.Fatalf("taken %v, err %v", taken, err)
	}
	e.served1Ended(t)
	must(t, os.Remove(e.sock))
	stranger, err := net.Listen("unix", e.sock)
	must(t, err)
	t.Cleanup(func() { _ = stranger.Close() })
	if err := e.p2.Serve(t.Context(), e.sock); err == nil {
		t.Fatal("Serve took a passed listener for a path that another file holds")
	}
}
