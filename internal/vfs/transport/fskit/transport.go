package fskit

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/majorcontext/motte/fskitwire"
	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/transport/direct"
)

const (
	// maxSocketPath is the longest path of a unix socket on macOS, the end byte of the name excluded.
	maxSocketPath = 103
	mountTimeout  = 30 * time.Second
	mountPoll     = 50 * time.Millisecond
)

type Options struct {
	// GroupDir is the app group container directory of the module. The socket of a workspace lies in it.
	GroupDir string
	Merged   merged.Options
	Mounter  Mounter
	SyncFS   func() error
}

type Transport struct {
	o Options

	ctx  context.Context
	stop context.CancelFunc
	wg   sync.WaitGroup

	mu   sync.Mutex
	held map[string]*Attachment
}

func New(o Options) *Transport {
	if o.Mounter == nil {
		o.Mounter = systemMounter{}
	}
	if o.SyncFS == nil {
		o.SyncFS = syncFS
	}
	ctx, stop := context.WithCancel(context.Background())
	return &Transport{o: o, ctx: ctx, stop: stop, held: map[string]*Attachment{}}
}

// Close stops the goroutines that finish parked rollbacks. A parked attachment keeps its mount and state.
func (t *Transport) Close() {
	t.stop()
	t.wg.Wait()
}

var (
	_ transport.Transport = (*Transport)(nil)
	_ transport.Validator = (*Transport)(nil)
	_ transport.Reclaimer = (*Transport)(nil)
)

// workspaceName is the name of the workspace in the mount URL and in the socket name: the directory of its state.
func workspaceName(w transport.Workspace) string { return filepath.Base(w.StateDir) }

func (t *Transport) socket(w transport.Workspace) string {
	return filepath.Join(t.o.GroupDir, fskitwire.SocketName(workspaceName(w)))
}

func (t *Transport) Validate(w transport.Workspace) error {
	name := workspaceName(w)
	switch {
	case t.o.GroupDir == "":
		return transport.Wrap(transport.ErrInvalid, "no group container directory is configured")
	case !validName(name):
		return transport.Wrap(transport.ErrInvalid, "the workspace name %q is not a URL host", name)
	case len(t.socket(w)) > maxSocketPath:
		return transport.Wrap(transport.ErrInvalid, "the socket path %q is over %d bytes", t.socket(w), maxSocketPath)
	}
	return nil
}

func validName(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '.' || r == '_' || r == '~') {
			return false
		}
	}
	return true
}

// Attach opens the merged view as package direct does, serves it on the socket and mounts it. It returns when a
// process can read Path. A failure undoes the steps in reverse order. When an unmount fails in that rollback, the
// transport keeps the attachment, the server and the store, because the mount still reaches them, and the next
// Attach or Release of the workspace finishes the rollback.
func (t *Transport) Attach(ctx context.Context, w transport.Workspace) (transport.Attachment, error) {
	if err := t.Validate(w); err != nil {
		if w.Host != nil {
			w.Host.Close()
		}
		return nil, err
	}
	if err := t.finishHeld(ctx, w.StateDir); err != nil {
		if w.Host != nil {
			w.Host.Close()
		}
		return nil, err
	}
	inner, err := direct.Transport{Merged: t.o.Merged}.Attach(ctx, w)
	if err != nil {
		return nil, err
	}
	a := &Attachment{Attachment: inner.(*direct.Attachment), mnt: t.o.Mounter, syncFS: t.o.SyncFS, path: w.Target,
		stateDir: w.StateDir, url: "motte://" + workspaceName(w), clk: clock.Or(w.Clock)}
	if err := a.start(ctx, t.socket(w)); err != nil {
		rctx, stop := a.bounded(context.WithoutCancel(ctx), mountTimeout)
		defer stop()
		if derr := a.Detach(rctx); derr != nil {
			t.park(w.StateDir, a)
			err = errors.Join(err, derr)
		}
		return nil, err
	}
	return a, nil
}

func (t *Transport) park(dir string, a *Attachment) {
	t.mu.Lock()
	t.held[dir] = a
	t.mu.Unlock()
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		err := a.retry(t.ctx, time.Time{}, func(ctx context.Context) error {
			c, done := a.bounded(ctx, mountTimeout)
			defer done()
			return a.Detach(c)
		})
		if err == nil {
			t.unpark(dir, a)
		}
	}()
}

func (t *Transport) unpark(dir string, a *Attachment) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.held[dir] == a {
		delete(t.held, dir)
	}
}

func (t *Transport) finishHeld(ctx context.Context, dir string) error {
	t.mu.Lock()
	a := t.held[dir]
	t.mu.Unlock()
	if a == nil {
		return nil
	}
	if err := a.Detach(ctx); err != nil {
		return err
	}
	t.unpark(dir, a)
	return nil
}

type Attachment struct {
	*direct.Attachment
	mnt      Mounter
	syncFS   func() error
	stateDir string
	url      string
	clk      clock.Clock
	srv      *Server
	served   chan struct{}
	stopSup  context.CancelFunc
	supDone  chan struct{}

	mu      sync.Mutex
	path    string
	paths   int
	mounted bool
	done    bool
}

var _ transport.Attachment = (*Attachment)(nil)

func (a *Attachment) start(ctx context.Context, sock string) error {
	srv, err := NewServer(ctx, a.FS(), a.Boot())
	if err != nil {
		return err
	}
	if err := os.Remove(sock); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	l, err := net.Listen("unix", sock)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return transport.Wrap(transport.ErrPrecondition, "the group container directory of %s does not exist", sock)
	case err != nil:
		return err
	}
	a.srv, a.served = srv, make(chan struct{})
	go func() { _ = srv.Serve(l); close(a.served) }()
	if err = os.Chmod(sock, 0o600); err == nil {
		err = os.MkdirAll(a.path, 0o755)
	}
	if err == nil {
		err = a.mountAt(ctx, a.path)
	}
	if err != nil {
		return err
	}
	var sup context.Context
	sup, a.stopSup = context.WithCancel(context.Background())
	a.supDone = make(chan struct{})
	go a.supervise(sup)
	return nil
}

func (a *Attachment) stop() {
	if a.srv != nil {
		a.srv.Close()
		<-a.served
	}
}

// mountAt mounts the volume at dir, which holds no mount of this attachment, and waits until dir can be read. A
// failure after the mount leaves it mounted, as the record says.
func (a *Attachment) mountAt(ctx context.Context, dir string) error {
	err := a.mnt.Mount(ctx, a.url, dir)
	if err != nil {
		if up, terr := a.mnt.Mounted(dir); terr == nil && !up {
			return err
		}
	}
	a.mu.Lock()
	a.path, a.mounted = dir, true
	a.mu.Unlock()
	if err != nil {
		return err
	}
	return a.waitReadable(ctx, dir)
}

// unmountLocked unmounts the volume and clears the record only when the mount table no longer lists it. A failure
// keeps the record and the path.
func (a *Attachment) unmountLocked(ctx context.Context) error {
	if !a.mounted {
		return nil
	}
	up, err := a.mnt.Mounted(a.path)
	if err != nil {
		return err
	}
	if up {
		if err := a.mnt.Unmount(ctx, a.path); err != nil {
			return err
		}
	}
	a.mounted = false
	return nil
}

func (a *Attachment) waitReadable(ctx context.Context, dir string) error {
	rctx, done := a.bounded(ctx, mountTimeout)
	defer done()
	for {
		up, err := a.mnt.Mounted(dir)
		if err != nil {
			return err
		}
		if up && a.mnt.Readable(rctx, dir) == nil {
			return nil
		}
		if err := rctx.Err(); err != nil {
			return a.expired(ctx, err, dir)
		}
		if err := clock.Wait(rctx, a.clk, mountPoll); err != nil {
			return a.expired(ctx, err, dir)
		}
	}
}

// bounded returns a context that ends with ctx or when the injected clock passes d, so a blocked call leaves at d.
func (a *Attachment) bounded(ctx context.Context, d time.Duration) (context.Context, func()) {
	c, cancel := context.WithCancel(ctx)
	t := a.clk.AfterFunc(d, cancel)
	return c, func() { t.Stop(); cancel() }
}

func (a *Attachment) expired(ctx context.Context, err error, dir string) error {
	if ctx.Err() != nil {
		return err
	}
	return transport.Wrap(transport.ErrUnavailable, "%s is not readable after %s", dir, mountTimeout)
}

func (a *Attachment) Path() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.path
}

// Barrier runs sync(2) from a goroutine that holds no lock, because the write calls that sync(2) provokes are
// answered by the server of this process, and then flushes the upper store.
func (a *Attachment) Barrier(ctx context.Context) error {
	done := make(chan error, 1)
	go func() { done <- a.syncFS() }()
	select {
	case err := <-done:
		if err != nil {
			return err
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	return a.Attachment.Barrier(ctx)
}

// Detach ends a recovery that runs, flushes, and only then unmounts, so a failed flush leaves the mount in place.
// It releases the state as package direct does and stops the server last. A failed step leaves the mount, the
// server and the store as they are, and the next call repeats only the steps that did not succeed.
func (a *Attachment) Detach(ctx context.Context) error {
	if a.stopSup != nil {
		a.stopSup()
		<-a.supDone
	}
	return a.detach(ctx)
}

func (a *Attachment) detach(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.done {
		return nil
	}
	if a.mounted {
		if err := a.Attachment.Barrier(ctx); err != nil {
			return err
		}
		if err := a.unmountLocked(ctx); err != nil {
			return err
		}
	}
	if err := a.Attachment.Detach(ctx); err != nil {
		return err
	}
	a.stop()
	a.done = true
	return nil
}

// Release unmounts what a process that died left for w, at the target and at each path that a recovery used, and
// removes the stale socket. It first finishes the rollback that a failed Attach left. It keeps the state and
// reports whether StateDir exists. A failed read of the mount table is an error.
func (t *Transport) Release(ctx context.Context, w transport.Workspace) (bool, error) {
	if err := t.finishHeld(ctx, w.StateDir); err != nil {
		return false, err
	}
	dirs, _ := filepath.Glob(filepath.Join(w.StateDir, "mount", "*"))
	var err error
	for _, d := range append([]string{w.Target}, dirs...) {
		up, merr := t.o.Mounter.Mounted(d)
		if merr != nil {
			return false, merr
		}
		if up {
			err = errors.Join(err, t.o.Mounter.Unmount(ctx, d))
		}
	}
	if err != nil {
		return false, err
	}
	if t.Validate(w) == nil {
		if rerr := os.Remove(t.socket(w)); rerr != nil && !errors.Is(rerr, fs.ErrNotExist) {
			return false, rerr
		}
	}
	_, serr := os.Stat(w.StateDir)
	return serr == nil, nil
}

func (t *Transport) Remove(_ context.Context, w transport.Workspace) error {
	return os.RemoveAll(w.StateDir)
}
