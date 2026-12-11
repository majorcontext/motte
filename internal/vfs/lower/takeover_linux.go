//go:build linux && (amd64 || arm64)

package lower

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/nodeid"
	"go.majorcontext.com/motte/internal/vfs/stage"
)

const (
	takeoverVersion  = 1
	takeoverDeadline = 5 * time.Second
	takeoverMaxMsg   = 4096

	abortWriteDeadline = time.Second
)

type goHook struct{}

var (
	ErrTakeoverRefused = errors.New("vfs: the serving process refused the takeover")
	ErrTakeoverFailed  = errors.New("vfs: the takeover failed")
)

// Hello is what the new process says first. The old process serves on and refuses when any field differs from its
// own, before it drains anything.
type Hello struct {
	Version      int `json:"version"`
	StateVersion int `json:"state"`
	LogScheme    int `json:"scheme"`
	MaxWrite     int `json:"max_write"`
	PageSize     int `json:"page_size"`
}

// NewHello describes this build.
func NewHello() Hello {
	return Hello{Version: takeoverVersion, StateVersion: handoffBlobVersion, LogScheme: nodeid.Scheme, MaxWrite: 1 << 20, PageSize: os.Getpagesize()}
}

// Handoff is the part of an Exported that the takeover uses.
type Handoff interface {
	FD() int
	State() []byte
	Rollback() error
	Done() error
}

// TakeoverServer lets a new process take over the mount that this process serves. The conversation on one connection
// is HELLO, REFUSE or (the drain, then OK), the descriptors and the state, READY, GO, SERVING. The old process sends ABORT
// and serves again when READY does not come within Deadline of the drain or when the connection ends before SERVING.
// After it sent GO it waits for SERVING without a limit, because the new process may be reading the device already. A
// new process that sees the connection end where GO should come knows that the old process died, which has no other way
// to end the connection, and serves.
type TakeoverServer struct {
	Hello    Hello
	Log      *os.File
	Export   func(context.Context) (Handoff, error)
	Deadline time.Duration
	Logf     func(format string, args ...any)
	OnStep   func(step string)
	peerUID  *int
}

func (s *TakeoverServer) step(name string) {
	if s.OnStep != nil {
		s.OnStep(name)
	}
}

func (s *TakeoverServer) logf(format string, args ...any) {
	if s.Logf != nil {
		s.Logf(format, args...)
	}
}

// Serve accepts one new process at a time. It returns nil after a takeover finished and the old process must end, and
// the error of the listener when that closes first.
func (s *TakeoverServer) Serve(ctx context.Context, ln *net.UnixListener) error {
	for {
		c, err := ln.AcceptUnix()
		if err != nil {
			return err
		}
		done := s.once(ctx, c)
		_ = c.Close()
		if done {
			return nil
		}
	}
}

func (s *TakeoverServer) once(ctx context.Context, c *net.UnixConn) bool {
	dl := s.Deadline
	if dl == 0 {
		dl = takeoverDeadline
	}
	want := os.Getuid()
	if s.peerUID != nil {
		want = *s.peerUID
	}
	if err := peerIs(c, want); err != nil {
		s.logf("takeover refused: %v", err)
		return false
	}
	_ = c.SetDeadline(time.Now().Add(dl))
	msg, err := readMsg(c)
	if err != nil {
		s.logf("takeover: no hello: %v", err)
		return false
	}
	var h Hello
	if err := json.Unmarshal(msg, &h); err != nil || h != s.Hello {
		s.logf("takeover refused: hello %q, want %+v", msg, s.Hello)
		_, _ = c.Write([]byte("REFUSE"))
		return false
	}
	_ = c.SetDeadline(time.Time{})
	ectx, cancel := context.WithTimeout(ctx, dl)
	s.step("before-export")
	e, err := s.Export(ectx)
	cancel()
	if err != nil {
		s.logf("takeover: export: %v", err)
		_, _ = c.Write([]byte("ERR " + err.Error()))
		return false
	}
	_ = c.SetDeadline(time.Now().Add(dl))
	if _, err := c.Write([]byte("OK")); err != nil {
		return s.rollback(c, e, "ok", err)
	}
	if err := sendHandoff(c, []int{e.FD(), int(s.Log.Fd())}, e.State()); err != nil {
		return s.rollback(c, e, "send", err)
	}
	s.step("sent")
	if err := expect(c, "READY"); err != nil {
		return s.rollback(c, e, "ready", err)
	}
	s.step("ready")
	_ = c.SetDeadline(time.Time{})
	if _, err := c.Write([]byte("GO")); err != nil {
		return s.rollback(c, e, "go", err)
	}
	s.step("go")
	if err := expect(c, "SERVING"); err != nil {
		return s.rollback(c, e, "serving", err)
	}
	if err := e.Done(); err != nil {
		s.logf("takeover: done: %v", err)
	}
	return true
}

func (s *TakeoverServer) rollback(c *net.UnixConn, e Handoff, step string, cause error) bool {
	s.logf("takeover failed at %s: %v; serving again", step, cause)
	_ = c.SetWriteDeadline(time.Now().Add(abortWriteDeadline))
	_, _ = c.Write([]byte("ABORT"))
	if err := e.Rollback(); err != nil {
		s.logf("takeover: rollback: %v", err)
	}
	return false
}

func expect(c *net.UnixConn, want string) error {
	msg, err := readMsg(c)
	if err != nil {
		return err
	}
	if string(msg) != want {
		return fmt.Errorf("got %q, want %s", msg, want)
	}
	return nil
}

func readMsg(c *net.UnixConn) ([]byte, error) {
	buf := make([]byte, takeoverMaxMsg+1)
	n, err := c.Read(buf)
	if err != nil {
		return nil, err
	}
	if n == 0 || n > takeoverMaxMsg {
		return nil, fmt.Errorf("a message of %d bytes", n)
	}
	return buf[:n], nil
}

func peerIs(c *net.UnixConn, uid int) error {
	raw, err := c.SyscallConn()
	if err != nil {
		return err
	}
	var cred *unix.Ucred
	var cerr error
	if err := raw.Control(func(fd uintptr) { cred, cerr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED) }); err != nil {
		return err
	}
	if cerr != nil {
		return cerr
	}
	if int(cred.Uid) != uid {
		return fmt.Errorf("a peer of user %d", cred.Uid)
	}
	return nil
}

// StageTakeover binds the socket of the old process at a name of its own beside path, and Commit renames it over path.
// Nothing removes the socket that another process serves at path before the commit.
// The directory may not have a group-write bit or any bit for others. The caller must see to it that every directory on
// the path is controlled by trusted principals.
func StageTakeover(path string) (*stage.Stage, error) {
	if path == "" {
		return nil, errors.New("vfs: the takeover socket needs a path")
	}
	if err := stage.CheckPath("handoff socket", path); err != nil {
		return nil, err
	}
	parent := stage.ParentOf(path)
	if parent == "" {
		parent = "."
	}
	st, err := os.Stat(parent)
	if err != nil {
		return nil, err
	}
	if st.Mode().Perm()&0o027 != 0 {
		return nil, fmt.Errorf("vfs: the directory of the takeover socket is open to its group for writing or to others")
	}
	return stage.New("handoff socket", path, ".h.", bindTakeover)
}

func bindTakeover(name string) (*net.UnixListener, error) {
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: name, Net: "unixpacket"})
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(name, 0o600); err != nil {
		_ = ln.Close()
		return nil, err
	}
	return ln, nil
}

// Adopted is what RequestTakeover hands to the caller before the new process starts to serve.
type Adopted interface {
	Start()
	Abandon() error
}

// RequestTakeover asks the process that serves the mount, through the socket at path, to hand it over. adopt turns the
// device, the node log and the state into a server that does not read yet. The result is false with no error when no
// process listens at path, so the caller mounts afresh. After it returns true the new process serves, and the old one
// has been told.
func RequestTakeover(ctx context.Context, path string, hello Hello, adopt func(dev, log *os.File, state []byte) (Adopted, error)) (bool, error) {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unixpacket", path)
	if err != nil {
		if errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ECONNREFUSED) {
			return false, nil
		}
		return false, err
	}
	c := conn.(*net.UnixConn)
	defer c.Close()
	if dl, ok := ctx.Deadline(); ok {
		_ = c.SetDeadline(dl)
	}
	b, _ := json.Marshal(hello)
	if _, err := c.Write(b); err != nil {
		return false, err
	}
	reply, err := readMsg(c)
	if err != nil {
		return false, err
	}
	switch {
	case string(reply) == "REFUSE":
		return false, ErrTakeoverRefused
	case string(reply) != "OK":
		return false, fmt.Errorf("%w: %s", ErrTakeoverFailed, reply)
	}
	files, state, err := recvHandoff(c, 2)
	if err != nil {
		return false, err
	}
	defer files[0].Close()
	defer files[1].Close()
	a, err := adopt(files[0], files[1], state)
	if err != nil {
		return false, err
	}
	if _, err := c.Write([]byte("READY")); err != nil {
		return false, errors.Join(err, a.Abandon())
	}
	msg, err := readMsg(c)
	switch {
	case err == nil && string(msg) == "GO":
		_ = c.SetDeadline(time.Time{})
		if f, ok := ctx.Value(goHook{}).(func()); ok {
			f()
		}
		if _, err := c.Write([]byte("SERVING")); err != nil && !errors.Is(err, syscall.EPIPE) && !errors.Is(err, syscall.ECONNRESET) {
			return false, errors.Join(err, a.Abandon())
		}
	case err == nil:
		return false, errors.Join(fmt.Errorf("%w: %s", ErrTakeoverFailed, msg), a.Abandon())
	case errors.Is(err, io.EOF):
	default:
		return false, errors.Join(fmt.Errorf("%w: %v", ErrTakeoverFailed, err), a.Abandon())
	}
	a.Start()
	return true, nil
}
