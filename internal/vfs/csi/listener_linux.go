//go:build linux

package csi

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/eintr"
	"go.majorcontext.com/motte/internal/vfs/sockguard"
)

// parkListener is the listener of csi.sock. Park stops accept without closing the descriptor, so a connect waits in the
// backlog of the kernel until a process accepts it: the new process after SERVING, or this one after Unpark.
type parkListener struct {
	ln     *net.UnixListener
	mu     sync.Mutex
	cond   *sync.Cond
	parked bool
	closed bool
	// accepting counts the accepts in the kernel, so that park can wait until none is left.
	accepting int
	// keep leaves the socket path in place on Close, because another process serves it.
	keep bool
	// path is where this process publishes the socket and id the file that it bound or adopted there. The bound name of
	// a passed listener can differ from path, so Close compares the file and never the name.
	path string
	id   fileID
}

type fileID struct{ dev, ino uint64 }

func idOf(path string) (fileID, error) {
	var st unix.Stat_t
	if err := eintr.Do(func() error { return unix.Lstat(path, &st) }); err != nil {
		return fileID{}, err
	}
	return fileID{uint64(st.Dev), st.Ino}, nil
}

func newParkListener(ln *net.UnixListener, path string, id fileID) *parkListener {
	ln.SetUnlinkOnClose(false)
	l := &parkListener{ln: ln, path: path, id: id}
	if id == (fileID{}) {
		l.id, _ = idOf(path)
	}
	l.cond = sync.NewCond(&l.mu)
	return l
}

// Accept never returns the timeout that Park uses to wake a blocked accept.
func (l *parkListener) Accept() (net.Conn, error) {
	for {
		l.mu.Lock()
		for l.parked && !l.closed {
			l.cond.Wait()
		}
		if l.closed {
			l.mu.Unlock()
			return nil, net.ErrClosed
		}
		l.accepting++
		l.mu.Unlock()
		c, err := l.ln.Accept()
		l.mu.Lock()
		l.accepting--
		l.cond.Broadcast()
		l.mu.Unlock()
		if errors.Is(err, os.ErrDeadlineExceeded) {
			continue
		}
		return c, err
	}
}

func (l *parkListener) Addr() net.Addr { return l.ln.Addr() }

func (l *parkListener) Close() error {
	l.mu.Lock()
	l.closed = true
	keep := l.keep
	l.cond.Broadcast()
	l.mu.Unlock()
	err := l.ln.Close()
	if !keep && l.path != "" {
		l.remove()
	}
	return err
}

// remove unlinks the socket path under the lock of the endpoint, and only when the file there is still the one that this
// process bound or adopted: a successor may have bound its own.
func (l *parkListener) remove() {
	lk, err := sockguard.Lock(l.path)
	if err != nil {
		return
	}
	defer lk.Close()
	if id, err := idOf(l.path); err == nil && id == l.id && l.id != (fileID{}) {
		_ = os.Remove(l.path)
	}
}

// staleSocket reports that the path holds no socket (ErrNotExist) or that it holds one that nobody serves. It fails
// closed on every other answer: a full backlog, a timeout, a permission error and a file that is not a socket leave the
// path alone.
func staleSocket(path string) (stale bool, err error) {
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if fi.Mode().Type() != os.ModeSocket {
		return false, fmt.Errorf("%s is not a socket", path)
	}
	d := net.Dialer{Timeout: time.Second}
	c, err := d.Dial("unix", path)
	switch {
	case err == nil:
		_ = c.Close()
		return false, fmt.Errorf("%w %s: a live plugin serves this endpoint: this start fails and the container restarts until that plugin ends", errSocketInUse, path)
	case errors.Is(err, syscall.ECONNREFUSED):
		return true, nil
	}
	return false, fmt.Errorf("the socket %s is neither served nor stale: %w", path, err)
}

// EndpointLive reports that a live process answers at socket. A path that is no socket, or one that is neither served nor
// stale, is an error and not an answer, so a caller that must not start beside a live plugin fails on it.
func EndpointLive(socket string) (bool, error) {
	if _, err := staleSocket(socket); err != nil {
		if errors.Is(err, errSocketInUse) {
			return true, nil
		}
		return false, err
	}
	return false, nil
}

func (l *parkListener) keepPath(keep bool) {
	l.mu.Lock()
	l.keep = keep
	l.mu.Unlock()
}

// park returns after the accept that was in the kernel has returned, so this process accepts no connection after park
// returns. A connection that the accept returned before then belongs to this process.
func (l *parkListener) park(ctx context.Context) error {
	l.mu.Lock()
	l.parked = true
	l.mu.Unlock()
	if err := l.ln.SetDeadline(unixEpoch); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { l.mu.Lock(); l.cond.Broadcast(); l.mu.Unlock() })
	defer stop()
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.accepting > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		l.cond.Wait()
	}
	return nil
}

func (l *parkListener) unpark() {
	l.mu.Lock()
	l.parked = false
	l.mu.Unlock()
	_ = l.ln.SetDeadline(noDeadline)
	l.cond.Broadcast()
}

// dup returns a duplicate of the listening descriptor. The File method of the listener would put the shared description
// into blocking mode, and the accept of this process would then block in the kernel.
func (l *parkListener) dup() (*os.File, error) {
	rc, err := l.ln.SyscallConn()
	if err != nil {
		return nil, err
	}
	var fd int
	var ferr error
	if err := rc.Control(func(s uintptr) { fd, ferr = unix.FcntlInt(s, unix.F_DUPFD_CLOEXEC, 3) }); err != nil {
		return nil, err
	}
	if ferr != nil {
		return nil, ferr
	}
	return os.NewFile(uintptr(fd), "csi.sock"), nil
}

// passedListener is a listener that a takeover brought, tied to the path that the old process offered and to the file
// that the path held then. The bound name of the descriptor can be a staging name after an earlier takeover, so it is
// never compared.
type passedListener struct {
	ln   *net.UnixListener
	path string
	id   fileID
	// instance is the whoami instance of a control listener.
	instance string
}

// adoptListener takes a passed descriptor for the path that the receiver serves. The file at that path must be a
// socket with exactly the device and inode that the sender recorded, so a regular file or a socket that replaced the
// sender's never becomes the endpoint.
func adoptListener(f *os.File, offered, socket string, want fileID) (*passedListener, error) {
	pl, err := adoptDescriptor(f, offered, socket)
	if err != nil {
		return nil, err
	}
	var st unix.Stat_t
	if err := eintr.Do(func() error { return unix.Lstat(offered, &st) }); err != nil || st.Mode&unix.S_IFMT != unix.S_IFSOCK || want == (fileID{}) || (fileID{uint64(st.Dev), st.Ino}) != want {
		_ = pl.Close()
		return nil, fmt.Errorf("%s holds no socket that the sender bound (%v)", offered, err)
	}
	return &passedListener{ln: pl, path: offered, id: want}, nil
}

// adoptDescriptor turns a passed descriptor into the listener of csi.sock. The old process offers the path at which it
// publishes the socket, and the new process compares the offer.
func adoptDescriptor(f *os.File, offered, socket string) (*net.UnixListener, error) {
	if socket == "" || offered != socket {
		return nil, fmt.Errorf("the passed listener is published at %q, not at %q", offered, socket)
	}
	rc, err := f.SyscallConn()
	if err != nil {
		return nil, err
	}
	var accepting, typ int
	var aerr, terr error
	if err := rc.Control(func(fd uintptr) {
		accepting, aerr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_ACCEPTCONN)
		typ, terr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_TYPE)
	}); err != nil {
		return nil, err
	}
	if err := errors.Join(aerr, terr); err != nil {
		return nil, err
	}
	if accepting != 1 || typ != unix.SOCK_STREAM {
		return nil, errors.New("the passed descriptor is not a listening stream socket")
	}
	l, err := net.FileListener(f)
	if err != nil {
		return nil, err
	}
	ul, ok := l.(*net.UnixListener)
	if !ok {
		_ = l.Close()
		return nil, fmt.Errorf("the passed listener is a %T, not a unix listener", l)
	}
	ul.SetUnlinkOnClose(false)
	return ul, nil
}

var (
	unixEpoch  = time.Unix(1, 0)
	noDeadline time.Time
)
