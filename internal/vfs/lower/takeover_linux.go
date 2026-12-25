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
	"regexp"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/nodeid"
	"go.majorcontext.com/motte/internal/vfs/stage"
)

const (
	takeoverVersion  = 1
	takeoverDeadline = 5 * time.Second
)

type goHook struct{}

var instanceName = regexp.MustCompile(`^[0-9a-f]{32}$`)

var (
	ErrTakeoverRefused = errors.New("vfs: the serving process refused the takeover")
	ErrTakeoverFailed  = errors.New("vfs: the takeover failed")
)

// Hello is what the new process says first. The old process serves on and refuses when any field differs from its
// own, before it drains anything.
type Hello struct {
	Version      int  `json:"version"`
	StateVersion int  `json:"state"`
	LogScheme    int  `json:"scheme"`
	MaxWrite     int  `json:"max_write"`
	PageSize     int  `json:"page_size"`
	Listener     bool `json:"listener,omitempty"`
	// Instance asks the old process to send its whoami instance with GO. The server clears it before it compares the rest,
	// and a decoder that does not know it ignores it, so an old server sends none.
	Instance bool `json:"instance,omitempty"`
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
	Control  Control
	peerUID  *int
}

// Control is the control socket of the old process, which a new process that asks for it receives with the mount. Dup
// returns a duplicate descriptor of the listener, which the caller closes, or -1 when the old process has no control
// server yet; it must leave the status flags of the open file description alone, because the old process goes on to
// accept on it. Path is the cleaned path at which the old process publishes the socket, or "" when it has none. Quiesce makes the old process stop accepting and close its idle connections, and returns only when it no longer accepts, or an error when that takes longer than the deadline of the takeover; Resume undoes it after
// a failure. Release runs after SERVING: it lets the answers that the old process owes finish, within a bound, and
// closes its listener.
type Control interface {
	Dup() (int, error)
	Path() string
	Quiesce(ctx context.Context) error
	Resume()
	Release()
}

// Instancer is a Control that also names the whoami instance of its control server. A new process that asks gets it with
// GO, so that a client that bound the instance reconnects to the same logical daemon; SetInstance runs before the new
// process serves.
type Instancer interface {
	Instance() string
	SetInstance(id string) bool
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
	err = json.Unmarshal(msg, &h)
	wantListener, wantInstance := h.Listener, h.Instance
	h.Listener, h.Instance = false, false
	if err != nil || h != s.Hello {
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
	ok := "OK"
	if wantListener && s.Control != nil {
		if p := s.Control.Path(); p != "" {
			ok += " " + p
		}
	}
	if _, err := c.Write([]byte(ok)); err != nil {
		return s.rollback(c, e, "ok", err)
	}
	fds := []int{e.FD(), int(s.Log.Fd())}
	if wantListener && s.Control != nil {
		fd, ferr := s.Control.Dup()
		if ferr != nil {
			return s.rollback(c, e, "listener", ferr)
		}
		if fd >= 0 {
			defer unix.Close(fd)
			fds = append(fds, fd)
		}
	}
	if err := sendHandoff(c, fds, e.State()); err != nil {
		return s.rollback(c, e, "send", err)
	}
	s.step("sent")
	msg, err = readMsg(c)
	quiesced := string(msg) == "READY listener" && len(fds) > 2
	if err == nil && string(msg) != "READY" && !quiesced {
		err = fmt.Errorf("got %q, want READY", msg)
	}
	if err != nil {
		return s.rollback(c, e, "ready", err)
	}
	s.step("ready")
	_ = c.SetDeadline(time.Time{})
	if quiesced {
		qctx, qcancel := context.WithTimeout(ctx, dl)
		qerr := s.Control.Quiesce(qctx)
		qcancel()
		if qerr != nil {
			return s.rollbackControl(c, e, "quiesce", qerr, true)
		}
	}
	goMsg := "GO"
	if in, ok := s.Control.(Instancer); ok && wantInstance {
		goMsg += " " + in.Instance()
	}
	if _, err := c.Write([]byte(goMsg)); err != nil {
		return s.rollbackControl(c, e, "go", err, quiesced)
	}
	s.step("go")
	if err := expect(c, "SERVING"); err != nil {
		return s.rollbackControl(c, e, "serving", err, quiesced)
	}
	if quiesced {
		s.Control.Release()
	}
	if err := e.Done(); err != nil {
		s.logf("takeover: done: %v", err)
	}
	return true
}

func (s *TakeoverServer) rollbackControl(c *net.UnixConn, e Handoff, step string, cause error, quiesced bool) bool {
	if quiesced {
		s.Control.Resume()
	}
	return s.rollback(c, e, step, cause)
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

// StageTakeover binds the socket of the old process at a name of its own beside path, and Commit renames it over path.
// Nothing removes the socket that another process serves at path before the commit.
// The directory may not have a group-write bit or any bit for others. The caller must see to it that every directory on
// the path is controlled by trusted principals.
func StageTakeover(path string, o stage.Options) (*stage.Stage, error) {
	if path == "" {
		return nil, errors.New("vfs: the takeover socket needs a path")
	}
	if err := stage.CheckPath("handoff socket", path); err != nil {
		return nil, err
	}
	o.Mask |= 0o027
	return stage.New("handoff socket", path, stage.Handoff, bindTakeover, o)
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

type takeoverOptions struct {
	offer    func(*os.File, string)
	adopted  func() bool
	instance func(id string) error
	peer     int
	gone     func() bool
}

// TakeoverOption changes what RequestTakeover asks for.
type TakeoverOption func(*takeoverOptions)

// WithControl asks the old process for its control listener. offer runs before adopt with the descriptor of the listener
// and the path at which the old process publishes it, and the descriptor stays open only until RequestTakeover returns;
// both are nil and empty when the old process does not pass one, as an old build does not. adopted runs after adopt
// succeeds and tells the old process whether the new process keeps the listener: the old process stops serving on it
// only then, and serves on it as before when adopted is false.
func WithControl(offer func(f *os.File, path string), adopted func() bool) TakeoverOption {
	return func(o *takeoverOptions) { o.offer, o.adopted = offer, adopted }
}

// WithInstance asks the old process for the whoami instance of its control server. set runs with it after GO and before
// the new process serves, only when the old process sent 32 lowercase hexadecimal digits, and an error of set fails the
// takeover. Any other text after GO fails the takeover, and an old process that sends none leaves the new process with an
// instance of its own.
func WithInstance(set func(id string) error) TakeoverOption {
	return func(o *takeoverOptions) { o.instance = set }
}

// WithPeer makes RequestTakeover check the process id and the user of the peer on the connection that it opens, before
// it sends a HELLO that can start a drain, and fail without a drain when they differ from pid and the user of the caller.
// gone, when it is not nil, reports whether the process that was proved to be pid has ended, as a handle on it knows; a
// process id alone can name another process that took the number. RequestTakeover fails without a drain when it is true.
func WithPeer(pid int, gone func() bool) TakeoverOption {
	return func(o *takeoverOptions) { o.peer, o.gone = pid, gone }
}

// probeHello is the HELLO of ProbeTakeover. It matches no server of any version.
const probeHello = `{"version":-1}`

// probeBound is the most that ProbeTakeover waits for the answer.
const probeBound = 5 * time.Second

// ProbeTakeover reports whether a process of the same user answers at the handoff socket path as a takeover server, and
// the process id of the peer. It sends a HELLO that no server of any version accepts, so the answer REFUSE comes before
// any drain and is the proof. It reports false with no error when nobody listens, and gives up after probeBound.
func ProbeTakeover(ctx context.Context, path string) (pid int, ok bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, probeBound)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unixpacket", path)
	if err != nil {
		if errors.Is(err, syscall.ENOENT) || errors.Is(err, syscall.ECONNREFUSED) {
			return 0, false, nil
		}
		return 0, false, err
	}
	c := conn.(*net.UnixConn)
	defer c.Close()
	defer context.AfterFunc(ctx, func() { _ = c.Close() })()
	cred, err := peerCred(c)
	if err != nil {
		return 0, false, err
	}
	if int(cred.Uid) != os.Getuid() {
		return 0, false, nil
	}
	if _, err := c.Write([]byte(probeHello)); err != nil {
		return 0, false, nil
	}
	reply, err := readMsg(c)
	return int(cred.Pid), err == nil && string(reply) == "REFUSE", nil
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
func RequestTakeover(ctx context.Context, path string, hello Hello, adopt func(dev, log *os.File, state []byte) (Adopted, error), opts ...TakeoverOption) (bool, error) {
	var o takeoverOptions
	for _, f := range opts {
		f(&o)
	}
	hello.Listener, hello.Instance = o.offer != nil, o.instance != nil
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
	if o.peer != 0 {
		cred, err := peerCred(c)
		if err != nil {
			return false, err
		}
		if o.gone != nil && o.gone() {
			return false, fmt.Errorf("%w: the process %d that holds the node cache has ended", ErrTakeoverFailed, o.peer)
		}
		if int(cred.Pid) != o.peer || int(cred.Uid) != os.Getuid() {
			return false, fmt.Errorf("%w: the process %d of user %d answers at the socket, not the process %d that holds the node cache", ErrTakeoverFailed, cred.Pid, cred.Uid, o.peer)
		}
	}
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
	offered, hasOffer := strings.CutPrefix(string(reply), "OK ")
	if !hasOffer {
		offered = ""
	}
	switch {
	case string(reply) == "REFUSE":
		return false, ErrTakeoverRefused
	case string(reply) != "OK" && !(hasOffer && o.offer != nil):
		return false, fmt.Errorf("%w: %s", ErrTakeoverFailed, reply)
	}
	most := 2
	if o.offer != nil {
		most = 3
	}
	files, state, err := recvHandoff(c, 2, most)
	if err != nil {
		return false, err
	}
	for _, f := range files {
		defer f.Close()
	}
	var ctl *os.File
	if o.offer != nil {
		if len(files) == 3 {
			ctl = files[2]
		}
		o.offer(ctl, offered)
	}
	a, err := adopt(files[0], files[1], state)
	if err != nil {
		return false, err
	}
	ready := "READY"
	if ctl != nil && o.adopted != nil && o.adopted() {
		ready += " listener"
	}
	if _, err := c.Write([]byte(ready)); err != nil {
		return false, errors.Join(err, a.Abandon())
	}
	return awaitGo(ctx, c, a, nil, o.instance)
}

// awaitGo is the end of a takeover on the side of the new process: it waits for GO, answers SERVING and starts the
// adopted server. The old process that died shows as a connection that ends where GO should come, and the new
// process then serves.
func awaitGo(ctx context.Context, c *net.UnixConn, a Adopted, onGo func(), setInstance func(string) error) (bool, error) {
	msg, err := readMsg(c)
	id, withID := strings.CutPrefix(string(msg), "GO ")
	if withID && (setInstance == nil || !instanceName.MatchString(id)) {
		return false, errors.Join(fmt.Errorf("%w: %q after GO", ErrTakeoverFailed, id), a.Abandon())
	}
	switch {
	case err == nil && (string(msg) == "GO" || withID):
		if withID {
			if err := setInstance(id); err != nil {
				return false, errors.Join(fmt.Errorf("%w: %v", ErrTakeoverFailed, err), a.Abandon())
			}
		}
		if onGo != nil {
			onGo()
		}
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
