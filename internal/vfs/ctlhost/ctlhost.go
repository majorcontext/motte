// Package ctlhost is the transport.Host of a workspace host that serves the control protocol on a unix socket.
package ctlhost

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"

	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/hist"
	"go.majorcontext.com/motte/internal/vfs/sockguard"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

// Host binds Sock for Srv and gives the node cache to the transport. OnPrepare, when set, runs at the Prepare step.
// Segments makes the cache keep small blobs in segment files.
type Host struct {
	Srv   *ctl.Server
	Cache *store.Cache
	Sock  string
	// Guard is the lock file that serializes the bind and the removal of Sock. It lies outside the control directory.
	Guard     string
	UID, GID  int
	Tel       tel.Telemetry
	OnPrepare func() error
	Segments  bool
	// FollowScratch, when set, makes Open follow the node cache that another process owns, with this private directory.
	FollowScratch string
	// Hist is the history directory of the repository, which the workspaces of the node share, and Commit is the commit
	// of the mount. Serve starts the hydrate of Commit in the background, and Close releases Hist.
	Hist   *hist.Dir
	Commit gitpack.SHA

	// life serializes the steps that run after the host serves (Prepare, the history open) against its retirement at
	// unpublish; it is the gate of this host only and is held across I/O.
	life    sync.Mutex
	retired bool

	mu      sync.Mutex
	l       net.Listener
	stop    func()
	closed  bool
	hydrate func()
	// id is the file that this host bound or adopted at Sock, and keep leaves it in place at Stop, because a new process
	// serves it.
	id   FileID
	keep bool
	lost bool
}

// FileID names a file by device and inode.
type FileID struct{ Dev, Ino uint64 }

// FileOf names the file at path, or the zero FileID when there is none.
func FileOf(path string) FileID {
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return FileID{}
	}
	return FileID{uint64(st.Dev), uint64(st.Ino)}
}

var _ transport.Host = (*Host)(nil)

func (h *Host) Prepare() error {
	if h.OnPrepare == nil {
		return nil
	}
	return h.OnPrepare()
}

func (h *Host) Open() error {
	if !h.Segments {
		return nil
	}
	var err error
	if h.FollowScratch != "" {
		err = h.Cache.UseSegmentsFollowing(h.FollowScratch)
	} else {
		err = h.Cache.UseSegments()
	}
	if err != nil {
		return fmt.Errorf("node cache: %w", err)
	}
	return nil
}

// guard takes the guard that Guard names, and returns nil when the host has none. The guard file must not lie in the
// control directory, because a workspace user can replace what that directory holds.
func (h *Host) guard() (*os.File, error) {
	if h.Guard == "" {
		return nil, nil
	}
	return sockguard.LockFile(h.Guard)
}

// Lost reports that Adopt found another file at Sock, so that this host owns nothing there.
func (h *Host) Lost() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lost
}

// Listen binds the control socket, unless Adopt gave the host a listener. The listener never unlinks the socket when it
// closes: Stop removes it only while it is still the file that this host bound or adopted.
func (h *Host) Listen() error {
	h.mu.Lock()
	adopted := h.l != nil
	h.mu.Unlock()
	if adopted {
		return nil
	}
	lk, err := h.guard()
	if err != nil {
		return fmt.Errorf("control socket: %w", err)
	}
	if lk != nil {
		defer lk.Close()
	}
	l, err := ctl.Listen(h.Sock, h.UID, h.GID)
	if err != nil {
		return err
	}
	if ul, ok := l.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false)
	}
	h.mu.Lock()
	h.l, h.id = l, FileOf(h.Sock)
	h.mu.Unlock()
	return nil
}

// Adopt gives the host the control listener that a takeover brought, and the file that the old process bound at Sock. It
// closes l and fails when Sock holds another file now: the path then belongs to whoever replaced it, and the host
// serves nothing and removes nothing.
func (h *Host) Adopt(l *net.UnixListener, id FileID) error {
	if now := FileOf(h.Sock); id == (FileID{}) || now != id {
		h.mu.Lock()
		h.lost = true
		h.mu.Unlock()
		_ = l.Close()
		return fmt.Errorf("the control socket %s is no longer the file that the takeover brought", h.Sock)
	}
	l.SetUnlinkOnClose(false)
	h.mu.Lock()
	h.l, h.id = l, id
	h.mu.Unlock()
	return nil
}

// ID is the file that this host bound or adopted at Sock, which a takeover passes to the new process.
func (h *Host) ID() FileID {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.id
}

// Dup returns a duplicate of the listening descriptor. The File method of the listener would put the shared
// description into blocking mode, and the accept of this process would then block in the kernel.
func (h *Host) Dup() (*os.File, error) {
	h.mu.Lock()
	l := h.l
	h.mu.Unlock()
	ul, ok := l.(*net.UnixListener)
	if !ok {
		return nil, errors.New("ctlhost: the host has no unix listener")
	}
	rc, err := ul.SyscallConn()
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
	return os.NewFile(uintptr(fd), "ctl.sock"), nil
}

// Park stops the host from accepting, without closing the listener, and returns when no accept is left or ctx ends. A
// connection that nobody accepted waits in the backlog.
func (h *Host) Park(ctx context.Context) error {
	if err := h.Srv.PauseContext(ctx); err != nil {
		return err
	}
	return h.Srv.Park(ctx)
}

// Unpark makes a parked host accept again.
func (h *Host) Unpark() { h.Srv.Resume() }

// Handover tells the host whether a new process serves its socket path, so that Stop leaves the path in place.
func (h *Host) Handover(keep bool) {
	h.mu.Lock()
	h.keep = keep
	h.mu.Unlock()
}

func (h *Host) Serve(w ctl.Workspace) {
	h.Srv.Workspace = w
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stop = serve(h.Srv, h.l, h.Tel)
	if !h.closed {
		h.hydrate = h.startHydrate()
	}
}

// startHydrate fetches the recent history of the commit in the background. A mount never fails because of it: a failure
// is logged and leaves the reads to the store.
func (h *Host) startHydrate() func() {
	src, ok := h.Srv.Store.(hist.Source)
	if h.Hist == nil || !ok {
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ctx, span := h.Tel.Start(ctx, "vfs.hydrate", attribute.String("commit", h.Commit.String()))
		res, err := h.Hist.Hydrate(ctx, src, h.Commit, hist.DefaultCommits)
		since := ""
		if res.Since != nil {
			since = res.Since.String()
		}
		unsupported := errors.Is(err, hist.ErrUnsupported)
		if unsupported {
			err = nil
		}
		tel.FinishTyped(span, err, attribute.Bool("requested", res.Requested), attribute.Int("commits", res.Commits),
			attribute.Int("objects", res.Objects), attribute.Int64("bytes", res.Bytes), attribute.String("since", since),
			attribute.Bool("unsupported", unsupported))
		if err != nil && !errors.Is(err, context.Canceled) {
			h.Tel.LogError(ctx, "vfs.hydrate failed", err)
		}
	}()
	return func() { cancel(); <-done }
}

func (h *Host) SetLayers(lp ctl.LayerPacker) { h.Srv.SetLayers(lp) }

func (h *Host) Stop() {
	h.mu.Lock()
	l, stop, hydrate, id, keep := h.l, h.stop, h.hydrate, h.id, h.keep
	h.l, h.stop, h.hydrate = nil, nil, nil
	h.mu.Unlock()
	if l != nil && !keep && id != (FileID{}) {
		defer func() {
			lk, err := h.guard()
			if err != nil {
				return
			}
			if lk != nil {
				defer lk.Close()
			}
			if FileOf(h.Sock) == id {
				_ = os.Remove(h.Sock)
			}
		}()
	}
	if hydrate != nil {
		hydrate()
	}
	switch {
	case stop != nil:
		stop()
	case l != nil:
		_ = l.Close()
	}
}

func (h *Host) Close() {
	h.mu.Lock()
	done, hydrate, hd := h.closed, h.hydrate, h.Hist
	h.closed, h.hydrate = true, nil
	h.mu.Unlock()
	if hydrate != nil {
		hydrate()
	}
	if !done {
		_ = h.Cache.Close()
		if hd != nil {
			hist.Release(hd)
		}
	}
}

// Hold takes the gate of the host. retire marks the host as gone, and only a caller that holds the gate may call it: a
// Live step that waited for the gate does not run afterwards, so it cannot recreate the state that the unpublish removes.
// A caller whose detach failed releases the gate without retire, so the host stays live for the steps that waited.
func (h *Host) Hold() (retire, release func()) {
	h.life.Lock()
	return func() { h.retired = true }, h.life.Unlock
}

// Live runs fn under the gate of the host and reports whether it ran: it does not run for a retired host.
func (h *Host) Live(fn func()) bool {
	h.life.Lock()
	defer h.life.Unlock()
	if h.retired {
		return false
	}
	fn()
	return true
}

// Closed reports that Close ran.
func (h *Host) Closed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.closed
}

// SetHistory gives a host that served without a history directory one, and starts the hydrate of commit when the host
// serves. The host owns d from then on and releases it at Close; a host that closed already releases it here. A host
// that has a history keeps it, and d is released.
func (h *Host) SetHistory(d *hist.Dir, commit gitpack.SHA) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || h.Hist != nil {
		hist.Release(d)
		return
	}
	h.Hist, h.Commit = d, commit
	h.Srv.SetHistory(d)
	if h.stop != nil && h.hydrate == nil {
		h.hydrate = h.startHydrate()
	}
}

// serve answers the control protocol on l until the returned stop function runs. Stop returns after every control
// connection is closed.
func serve(srv *ctl.Server, l net.Listener, t tel.Telemetry) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := srv.Serve(ctx, l); err != nil {
			t.LogError(ctx, "control socket failed", err)
		}
	}()
	return func() { cancel(); <-done }
}
