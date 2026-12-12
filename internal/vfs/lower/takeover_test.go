//go:build linux && (amd64 || arm64)

package lower

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type fakeHandoff struct{ fd int }

func (f fakeHandoff) FD() int         { return f.fd }
func (f fakeHandoff) State() []byte   { return []byte("state") }
func (f fakeHandoff) Rollback() error { return nil }
func (f fakeHandoff) Done() error     { return nil }

type fakeAdopted struct {
	started, abandoned bool
	onStart            func()
}

func (a *fakeAdopted) Start() {
	if a.onStart != nil {
		a.onStart()
	}
	a.started = true
}
func (a *fakeAdopted) Abandon() error { a.abandoned = true; return nil }

func privateDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "p")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func adoptWith(a *fakeAdopted) func(_, _ *os.File, _ []byte) (Adopted, error) {
	return func(_, _ *os.File, _ []byte) (Adopted, error) { return a, nil }
}

func fakeOldServer(t *testing.T, script func(c *net.UnixConn)) (string, chan struct{}) {
	t.Helper()
	dir := privateDir(t)
	sock := filepath.Join(dir, "handoff.sock")
	ln, err := listenTakeover(sock)
	if err != nil {
		t.Fatal(err)
	}
	dev, err := os.Create(filepath.Join(dir, "dev"))
	if err != nil {
		t.Fatal(err)
	}
	over := make(chan struct{})
	t.Cleanup(func() { _ = ln.Close(); _ = dev.Close() })
	go func() {
		defer close(over)
		c, err := ln.AcceptUnix()
		if err != nil {
			return
		}
		defer c.Close()
		if _, err := readMsg(c); err != nil {
			return
		}
		_, _ = c.Write([]byte("OK"))
		_ = sendHandoff(c, []int{int(dev.Fd()), int(dev.Fd())}, []byte("state"))
		script(c)
	}()
	return sock, over
}

func TestANewProcessActsOnWhatTheOldProcessSays(t *testing.T) {
	t.Parallel()
	ready := func(c *net.UnixConn) { _ = expect(c, "READY") }
	for _, c := range []struct {
		name                      string
		script                    func(*net.UnixConn)
		waitClosed                bool
		taken, started, abandoned bool
	}{
		{"ABORT instead of GO", func(c *net.UnixConn) { ready(c); _, _ = c.Write([]byte("ABORT")) }, false, false, false, true},
		{"the end before READY", func(*net.UnixConn) {}, true, false, false, true},
		{"the end instead of GO", ready, false, true, true, false},
		{"GO and then the end", func(c *net.UnixConn) { ready(c); _, _ = c.Write([]byte("GO")) }, false, true, true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			sock, over := fakeOldServer(t, c.script)
			a := &fakeAdopted{}
			taken, err := RequestTakeover(t.Context(), sock, NewHello(), func(_, _ *os.File, _ []byte) (Adopted, error) {
				if c.waitClosed {
					<-over
				}
				return a, nil
			})
			if taken != c.taken || (err == nil) != c.taken || a.started != c.started || a.abandoned != c.abandoned {
				t.Fatalf("RequestTakeover = %v, %v, started %v, abandoned %v", taken, err, a.started, a.abandoned)
			}
		})
	}
}

func TestANewProcessReadsNoRequestBeforeItSentSERVINGAndKeepsNoDeadlineAfterGo(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	t.Cleanup(sync.OnceFunc(func() { close(release) }))
	var oc atomic.Pointer[net.UnixConn]
	sock, _ := fakeOldServer(t, func(c *net.UnixConn) {
		_ = expect(c, "READY")
		oc.Store(c)
		_, _ = c.Write([]byte("GO"))
		<-release
	})
	a := &fakeAdopted{onStart: func() {
		raw, _ := oc.Load().SyscallConn()
		n := -1
		_ = raw.Control(func(fd uintptr) {
			n, _, _ = syscall.Recvfrom(int(fd), make([]byte, 16), syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
		})
		if n != len("SERVING") {
			t.Errorf("the new process started with %d bytes of SERVING sent", n)
		}
	}}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ctx = context.WithValue(ctx, goHook{}, func() { <-ctx.Done() }) //lint:allow wallclock the deadline is a real socket deadline that the netpoller enforces, and a synctest bubble cannot expire it
	if taken, err := RequestTakeover(ctx, sock, NewHello(), adoptWith(a)); !taken || err != nil || !a.started {
		t.Fatalf("RequestTakeover = %v, %v, started %v", taken, err, a.started)
	}
}

func TestATakeoverIsRefusedBeforeAnyDrain(t *testing.T) {
	t.Parallel()
	uid := os.Getuid() + 1
	bad := NewHello()
	bad.StateVersion++
	for _, c := range []struct {
		name  string
		hello Hello
		uid   *int
		want  error
	}{{"another state version", bad, nil, ErrTakeoverRefused}, {"a peer of another user", NewHello(), &uid, nil}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			dir := privateDir(t)
			sock := filepath.Join(dir, "handoff.sock")
			ln, err := listenTakeover(sock)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = ln.Close() })
			drained := false
			srv := &TakeoverServer{Hello: NewHello(), peerUID: c.uid, Export: func(context.Context) (Handoff, error) { drained = true; return nil, errors.New("drained") }}
			go func() { _ = srv.Serve(t.Context(), ln) }()
			a := &fakeAdopted{}
			taken, err := RequestTakeover(t.Context(), sock, c.hello, adoptWith(a))
			if taken || err == nil || (c.want != nil && !errors.Is(err, c.want)) || drained || a.started {
				t.Fatalf("RequestTakeover = %v, %v, drained %v", taken, err, drained)
			}
		})
	}
}

func TestATakeoverWithNoProcessToTakeFromIsNotAnError(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: filepath.Join(dir, "gone.sock"), Net: "unixpacket"})
	if err != nil {
		t.Fatal(err)
	}
	ln.SetUnlinkOnClose(false)
	_ = ln.Close()
	for _, name := range []string{"none.sock", "gone.sock"} {
		if taken, err := RequestTakeover(t.Context(), filepath.Join(dir, name), NewHello(), nil); taken || err != nil {
			t.Fatalf("%s: %v, %v, want false and no error", name, taken, err)
		}
	}
}
