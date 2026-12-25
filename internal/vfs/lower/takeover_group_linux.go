//go:build linux && (amd64 || arm64)

package lower

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"syscall"
	"time"
)

const (
	// GroupDeadline bounds one takeover of a group, from the HELLO to READY: the freeze wait, every export step, the
	// send and the adoption of the new process all count in it. After GO the old process waits without a limit.
	GroupDeadline = 25 * time.Second
	// GroupFreezeWait is the most that the old process waits for calls in flight before it refuses the takeover. It
	// counts inside GroupDeadline.
	GroupFreezeWait = 10 * time.Second
	// GroupParkWait bounds the old process from READY to the end of the GO write: Park and the write both count in it.
	// It is the one wait that the new process cannot bound, because a timeout there could discard a GO in flight.
	GroupParkWait = 5 * time.Second
	// TerminationGrace is the grace period that a deployment gives the old process: one full attempt, a retry by the
	// new process after an ABORT, and one more freeze wait for the end of the old process.
	TerminationGrace = 2*GroupDeadline + GroupFreezeWait

	// GroupMetaMax is the most that the metadata of a group may hold; the header frame of the wire holds it.
	GroupMetaMax = 8 << 20

	groupVersion    = 102
	groupMaxItemFDs = 8
	groupMaxItems   = 4096
)

// GroupItem is one lower of a group: the descriptors that travel with it and its state.
type GroupItem struct {
	Files []*os.File
	State []byte
}

// GroupExport is what a GroupServer moves. Meta is opaque to this package. Items are sent one message each, so the
// descriptors of a message never pass the limit of SCM_RIGHTS. Rollback and Done own the descriptors of the items.
type GroupExport interface {
	Meta() []byte
	Items() []GroupItem
	Rollback() error
	Done() error
}

// GroupParker is implemented by an export that holds listeners that move with the group. Park stops every accept on
// them without closing them, after READY and before GO, so a connect waits in the backlog. It returns an error when ctx
// ends first, and the server then rolls back. Unpark makes the old process
// accept again, and the server calls it only on a failure before it sent GO. After GO the new process serves whatever
// the connection does, so the old process stays parked and Done ends it.
type GroupParker interface {
	Park(ctx context.Context) error
	Unpark()
}

// NewGroupHello describes this build for a group takeover. Its Version differs from that of a one-mount takeover, so
// a server of either kind refuses a HELLO of the other kind before it drains anything.
func NewGroupHello() Hello {
	h := NewHello()
	h.Version = groupVersion
	return h
}

// GroupServer lets a new process take over a group of lowers that this process serves. The conversation is that of
// TakeoverServer, with the descriptors and states of every item after OK: HELLO, REFUSE or (the export, then OK), the
// items, READY, GO, SERVING. The old process sends ABORT and serves again when READY does not come within Deadline of
// the HELLO or any step before GO fails. After GO the takeover is committed: Done ends the old process.
type GroupServer struct {
	Hello    Hello
	Export   func(ctx context.Context, listeners bool) (GroupExport, error)
	Deadline time.Duration
	Logf     func(format string, args ...any)
	// Debugf gets the first HELLO of ProbeTakeover. The later ones are not logged, because the program that watches a rollout repeats it.
	Debugf func(format string, args ...any)
	OnStep func(step string)
	// BeforeGO runs after the park and before GO is written. An error refuses the takeover as any failure before GO: the old
	// process rolls back and serves again.
	BeforeGO func() error
	// OnFatal runs when the accept loop fails for a reason that is no temporary error, before the listener closes, so a
	// caller that publishes the listener can stop first.
	OnFatal func()
	// ParkWait replaces GroupParkWait when it is not zero.
	ParkWait    time.Duration
	probed      bool
	peerUID     *int
	accept      func(*net.UnixListener) (*net.UnixConn, error)
	acceptPause func(ctx context.Context, failed int) bool
}

const acceptPauseCap = time.Second

func temporaryAccept(err error) bool {
	return errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) || errors.Is(err, syscall.ECONNABORTED) || errors.Is(err, syscall.EINTR)
}

// acceptPause waits before the next accept after a temporary error, longer after each failure up to a cap, and reports
// false when ctx ends first.
func acceptPause(ctx context.Context, failed int) bool {
	t := time.NewTimer(min(5*time.Millisecond<<min(failed, 8), acceptPauseCap))
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

type groupHeader struct {
	Items int    `json:"items"`
	Meta  []byte `json:"meta"`
}

func (s *GroupServer) step(name string) {
	if s.OnStep != nil {
		s.OnStep(name)
	}
}

func (s *GroupServer) logf(format string, args ...any) {
	if s.Logf != nil {
		s.Logf(format, args...)
	}
}

// Serve accepts one new process at a time. It returns nil after a takeover finished and the old process must end, and
// the error of the listener when that closes first. A temporary accept error (too many files, an aborted connection, a
// signal) is retried with a growing pause; any other error closes the listener, so that a connect is refused and no
// socket listens without a server, and Serve returns it.
func (s *GroupServer) Serve(ctx context.Context, ln *net.UnixListener) error {
	failed := 0
	for {
		accept := s.accept
		if accept == nil {
			accept = (*net.UnixListener).AcceptUnix
		}
		c, err := accept(ln)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return err
			}
			if temporaryAccept(err) {
				pause := s.acceptPause
				if pause == nil {
					pause = acceptPause
				}
				if pause(ctx, failed) {
					failed++
					continue
				}
			}
			s.logf("group takeover: the listener stops serving and closes: %v", err)
			if s.OnFatal != nil {
				s.OnFatal()
			}
			_ = ln.Close()
			return err
		}
		failed = 0
		done := s.once(ctx, c)
		_ = c.Close()
		if done {
			return nil
		}
	}
}

func (s *GroupServer) once(ctx context.Context, c *net.UnixConn) bool {
	dl := s.Deadline
	if dl == 0 {
		dl = GroupDeadline
	}
	want := os.Getuid()
	if s.peerUID != nil {
		want = *s.peerUID
	}
	if err := peerIs(c, want); err != nil {
		s.logf("group takeover refused: %v", err)
		return false
	}
	end := time.Now().Add(dl)
	_ = c.SetDeadline(end)
	msg, err := readMsg(c)
	if err != nil {
		if !errors.Is(err, io.EOF) {
			s.logf("group takeover: no hello: %v", err)
		}
		return false
	}
	var h Hello
	err = json.Unmarshal(msg, &h)
	listeners := h.Listener
	h.Listener = false
	if err != nil || h != s.Hello {
		switch {
		case string(msg) != probeHello:
			s.logf("group takeover refused: hello %q, want %+v", msg, s.Hello)
		case !s.probed && s.Debugf != nil:
			s.Debugf("group takeover: the first probe is refused; later ones are not logged")
		}
		s.probed = s.probed || string(msg) == probeHello
		_, _ = c.Write([]byte("REFUSE"))
		return false
	}
	ectx, cancel := context.WithDeadline(ctx, end)
	s.step("before-export")
	e, err := s.Export(ectx, listeners)
	cancel()
	if err != nil {
		s.logf("group takeover: export: %v", err)
		reply := "ERR " + err.Error()
		_, _ = c.Write([]byte(reply[:min(len(reply), takeoverMaxMsg)]))
		return false
	}
	if len(e.Meta()) > GroupMetaMax {
		return s.rollback(c, e, "meta", fmt.Errorf("%d bytes of metadata, over %d", len(e.Meta()), GroupMetaMax))
	}
	items := e.Items()
	if _, err := c.Write([]byte("OK")); err != nil {
		return s.rollback(c, e, "ok", err)
	}
	head, _ := json.Marshal(groupHeader{Items: len(items), Meta: e.Meta()})
	if err := sendHandoff(c, nil, head); err != nil {
		return s.rollback(c, e, "header", err)
	}
	for i, it := range items {
		fds := make([]int, len(it.Files))
		for j, f := range it.Files {
			fds[j] = int(f.Fd())
		}
		if err := sendHandoff(c, fds, it.State); err != nil {
			return s.rollback(c, e, fmt.Sprintf("item %d", i), err)
		}
	}
	s.step("sent")
	if err := expect(c, "READY"); err != nil {
		return s.rollback(c, e, "ready", err)
	}
	s.step("ready")
	pw := cmp.Or(s.ParkWait, GroupParkWait)
	pctx, pcancel := context.WithTimeout(ctx, pw)
	defer pcancel()
	pdl, _ := pctx.Deadline()
	_ = c.SetDeadline(pdl)
	if p, ok := e.(GroupParker); ok {
		if err := p.Park(pctx); err != nil {
			return s.rollback(c, e, "park", err)
		}
		s.step("parked")
	}
	if err := pctx.Err(); err != nil {
		return s.rollback(c, e, "park", err)
	}
	if s.BeforeGO != nil {
		if err := s.BeforeGO(); err != nil {
			return s.rollback(c, e, "before-go", err)
		}
	}
	if _, err := c.Write([]byte("GO")); err != nil {
		return s.rollback(c, e, "go", err)
	}
	_ = c.SetDeadline(time.Time{})
	s.step("go")
	if err := expect(c, "SERVING"); err != nil {
		s.logf("group takeover: no SERVING after GO: %v; the new process serves, and this process stays parked and frozen", err)
	}
	if err := e.Done(); err != nil {
		s.logf("group takeover: done: %v", err)
	}
	return true
}

func (s *GroupServer) rollback(c *net.UnixConn, e GroupExport, step string, cause error) bool {
	s.logf("group takeover failed at %s: %v; serving again", step, cause)
	_ = c.SetWriteDeadline(time.Now().Add(abortWriteDeadline))
	_, _ = c.Write([]byte("ABORT"))
	if err := e.Rollback(); err != nil {
		s.logf("group takeover: rollback: %v", err)
	}
	if p, ok := e.(GroupParker); ok {
		p.Unpark()
	}
	return false
}

// RequestGroupTakeover asks the process that serves a group, through the socket at path, to hand it over. adopt turns
// the metadata, the descriptors and the states into servers that do not read yet. Its context ends at the deadline of
// the takeover (GroupDeadline from the call, or the deadline of ctx when that is earlier), so only work that serves
// later may outlive it. adopt may use the descriptors only until it returns: the call closes them then. The result is
// false with no error when no process listens at path, and with ErrTakeoverFailed when the peer is not a process of this user. A cancelled ctx closes the connection until READY is written (a committed flag under a mutex marks the cutoff) and a cancelled or expired ctx before READY abandons the adoption and sends no READY; after READY the call waits for GO, ABORT or the end of the connection, and the end without GO abandons.
func RequestGroupTakeover(ctx context.Context, path string, hello Hello, adopt func(ctx context.Context, meta []byte, items []GroupItem) (Adopted, error), opts ...GroupOption) (bool, error) {
	var cfg groupClient
	for _, o := range opts {
		o(&cfg)
	}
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
	var mu sync.Mutex
	committed := false
	stop := context.AfterFunc(ctx, func() {
		mu.Lock()
		defer mu.Unlock()
		if !committed {
			_ = c.Close()
		}
	})
	defer stop()
	if err := peerIs(c, os.Getuid()); err != nil {
		return false, fmt.Errorf("%w: %v", ErrTakeoverFailed, err)
	}
	if cfg.peer != nil {
		cred, err := peerCred(c)
		pidfd := -1
		if err == nil {
			pidfd, err = peerPidfd(c)
		}
		if err == nil {
			err = cfg.peer(GroupPeer{PID: int(cred.Pid), PidFD: pidfd})
		}
		if err != nil {
			return false, fmt.Errorf("%w: %v", ErrTakeoverFailed, err)
		}
	}
	end := time.Now().Add(GroupDeadline)
	if dl, ok := ctx.Deadline(); ok && dl.Before(end) {
		end = dl
	}
	_ = c.SetDeadline(end)
	b, _ := json.Marshal(hello)
	if _, err := c.Write(b); err != nil {
		return false, err
	}
	reply, err := readMsg(c)
	if err != nil {
		return false, err
	}
	switch string(reply) {
	case "OK":
	case "REFUSE":
		return false, ErrTakeoverRefused
	default:
		return false, fmt.Errorf("%w: %s", ErrTakeoverFailed, reply)
	}
	meta, items, err := recvGroup(c)
	if err != nil {
		return false, err
	}
	actx, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	a, err := adopt(actx, meta, items)
	closeItems(items)
	if err != nil {
		return false, err
	}
	mu.Lock()
	if err := actx.Err(); err != nil {
		mu.Unlock()
		return false, errors.Join(context.Cause(actx), a.Abandon())
	}
	if f, ok := ctx.Value(groupCommitHook{}).(func()); ok {
		f()
	}
	committed = true
	mu.Unlock()
	if _, err := c.Write([]byte("READY")); err != nil {
		return false, errors.Join(err, a.Abandon())
	}
	return cfg.awaitGo(ctx, c, a)
}

// GroupOption changes what RequestGroupTakeover does.
type GroupOption func(*groupClient)

type groupClient struct {
	logf func(format string, args ...any)
	peer func(GroupPeer) error
}

// GroupPeer is the process at the other end of the connection that carries HELLO. PidFD is the handle on it that the
// kernel gives for that connection (SO_PEERPIDFD), or -1 when the kernel has no such option; the check owns it and
// closes it on every return that does not keep it.
type GroupPeer struct{ PID, PidFD int }

// WithGroupPeer sets a check of the process at the other end of the connection that carries HELLO. It runs on that
// connection before HELLO is written, so a check that uses the handle of the connection binds the proof of the identity
// to the process that the takeover drains. A failure refuses before the old side sees HELLO.
func WithGroupPeer(check func(GroupPeer) error) GroupOption {
	return func(g *groupClient) { g.peer = check }
}

// WithGroupLog sets the function that receives the write errors that the new process ignores after GO.
func WithGroupLog(logf func(format string, args ...any)) GroupOption {
	return func(g *groupClient) { g.logf = logf }
}

type groupWriteHook struct{}

type groupCommitHook struct{}

// awaitGo waits for GO, ABORT or the end of the connection, whatever ctx does: once READY is written the old process
// may have parked its listeners and will not serve again after GO. Only a GO commits. After it the new process always
// serves, and a SERVING that cannot be written is logged.
func (g *groupClient) awaitGo(ctx context.Context, c *net.UnixConn, a Adopted) (bool, error) {
	_ = c.SetDeadline(time.Time{})
	msg, err := readMsg(c)
	if err != nil || string(msg) != "GO" {
		return false, errors.Join(fmt.Errorf("%w: no GO (%q): %v", ErrTakeoverFailed, msg, err), a.Abandon())
	}
	if f, ok := ctx.Value(groupWriteHook{}).(func(*net.UnixConn)); ok {
		f(c)
	}
	if _, err := c.Write([]byte("SERVING")); err != nil && g.logf != nil {
		g.logf("group takeover: SERVING not written after GO: %v; serving", err)
	}
	a.Start()
	return true, nil
}

func recvGroup(c *net.UnixConn) (meta []byte, items []GroupItem, err error) {
	_, raw, err := recvHandoff(c, 0, 0)
	if err != nil {
		return nil, nil, err
	}
	var h groupHeader
	if err := json.Unmarshal(raw, &h); err != nil || h.Items < 0 || h.Items > groupMaxItems || len(h.Meta) > GroupMetaMax {
		return nil, nil, fmt.Errorf("%w: the group header names %d items and %d bytes of metadata: %v", ErrHandoffState, h.Items, len(h.Meta), err)
	}
	defer func() {
		if err != nil {
			closeItems(items)
			items = nil
		}
	}()
	for range h.Items {
		files, state, ierr := recvHandoff(c, 0, groupMaxItemFDs)
		if ierr != nil {
			return nil, items, ierr
		}
		items = append(items, GroupItem{Files: files, State: state})
	}
	return h.Meta, items, nil
}

func closeItems(items []GroupItem) {
	for _, it := range items {
		for _, f := range it.Files {
			_ = f.Close()
		}
	}
}
