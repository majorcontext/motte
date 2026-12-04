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

// Transport serves each workspace as a merged.FS on a unix socket and mounts it with the FSKit module.
type Transport struct {
	// Group is the app group container directory of the module. The socket of a workspace lies in it.
	Group string
	// Merged holds the options of merged.Open that the workspace does not decide, as in package direct.
	Merged merged.Options
	// Mounter is the system mount when nil.
	Mounter Mounter
	// SyncFS is sync(2) when nil.
	SyncFS func() error
}

var (
	_ transport.Transport = Transport{}
	_ transport.Validator = Transport{}
)

// workspaceName is the name of the workspace in the mount URL and in the socket name: the directory of its state.
func workspaceName(w transport.Workspace) string { return filepath.Base(w.StateDir) }

func (t Transport) socket(w transport.Workspace) string {
	return filepath.Join(t.Group, fskitwire.SocketName(workspaceName(w)))
}

// Validate refuses a workspace whose name is no URL host, and a group directory that leaves no room for the
// socket name.
func (t Transport) Validate(w transport.Workspace) error {
	name := workspaceName(w)
	switch {
	case t.Group == "":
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
// process can read Path. A failure undoes the steps in reverse order.
func (t Transport) Attach(ctx context.Context, w transport.Workspace) (transport.Attachment, error) {
	if err := t.Validate(w); err != nil {
		if w.Host != nil {
			w.Host.Close()
		}
		return nil, err
	}
	inner, err := direct.Transport{Merged: t.Merged}.Attach(ctx, w)
	if err != nil {
		return nil, err
	}
	a := &Attachment{Attachment: inner.(*direct.Attachment), mnt: t.Mounter, syncFS: t.SyncFS, path: w.Target}
	if a.mnt == nil {
		a.mnt = systemMounter{}
	}
	if a.syncFS == nil {
		a.syncFS = syncFS
	}
	if err := a.start(ctx, t.socket(w), "motte://"+workspaceName(w), clock.Or(w.Clock)); err != nil {
		return nil, errors.Join(err, a.Attachment.Detach(ctx))
	}
	return a, nil
}

// Attachment is a workspace that the FSKit module shows at Path.
type Attachment struct {
	*direct.Attachment
	mnt    Mounter
	syncFS func() error
	path   string
	srv    *Server
	served chan struct{}

	mu      sync.Mutex
	mounted bool
	done    bool
}

var _ transport.Attachment = (*Attachment)(nil)

func (a *Attachment) start(ctx context.Context, sock, url string, clk clock.Clock) error {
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
		err = a.mnt.Mount(ctx, url, a.path)
	}
	if err == nil {
		a.mounted = true
		err = a.waitReadable(ctx, clk)
	}
	if err != nil {
		err = errors.Join(err, a.unmount(ctx))
		a.stop()
	}
	return err
}

func (a *Attachment) stop() {
	a.srv.Close()
	<-a.served
}

func (a *Attachment) unmount(ctx context.Context) error {
	if !a.mounted {
		return nil
	}
	if err := a.mnt.Unmount(ctx, a.path); err != nil {
		return err
	}
	a.mounted = false
	return nil
}

func (a *Attachment) waitReadable(ctx context.Context, clk clock.Clock) error {
	deadline := clk.Now().Add(mountTimeout)
	for {
		ok, err := a.mnt.Mounted(a.path)
		if err != nil {
			return err
		}
		if ok && readable(a.path) {
			return nil
		}
		if !clk.Now().Before(deadline) {
			return transport.Wrap(transport.ErrUnavailable, "%s is not readable after %s", a.path, mountTimeout)
		}
		if err := clock.Wait(ctx, clk, mountPoll); err != nil {
			return err
		}
	}
}

func (a *Attachment) Path() string { return a.path }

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

// Detach unmounts, then flushes and releases the state as package direct does. A failure at either step leaves
// the server running, and the next call repeats only the steps that did not succeed.
func (a *Attachment) Detach(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.done {
		return nil
	}
	if err := a.unmount(ctx); err != nil {
		return err
	}
	if err := a.Attachment.Detach(ctx); err != nil {
		return err
	}
	a.stop()
	a.done = true
	return nil
}
