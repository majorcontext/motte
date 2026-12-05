package fskit

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/majorcontext/motte/fskitwire"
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
	return &Transport{o: o, held: map[string]*Attachment{}}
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
// owner of the attachment keeps the server and the store, because the mount still reaches them, retries for one
// recovery window, and then waits for the next Attach or Release of the workspace.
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
	a := newAttachment(inner.(*direct.Attachment), t.o, w)
	a.onExit = func() { t.unpark(w.StateDir, a) }
	if err := a.start(ctx, t.socket(w)); err != nil {
		a.rolling = true
		t.mu.Lock()
		t.held[w.StateDir] = a
		t.mu.Unlock()
		go a.run()
		rctx, stop := a.bounded(context.WithoutCancel(ctx), mountTimeout)
		defer stop()
		return nil, errors.Join(err, a.Detach(rctx))
	}
	go a.run()
	return a, nil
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
	return a.Detach(ctx)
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
