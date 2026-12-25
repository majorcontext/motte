//go:build linux && (amd64 || arm64)

package repos

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/lower"
)

var _ lower.Movable = (*rawFS)(nil)

var intreeOpts = lower.MountOpts{DefaultPermission: true}

// Mount is a file system that the in-tree server serves, which another process can take over.
type Mount struct {
	f    *FS
	in   *lower.Intree
	lost atomic.Bool
}

// MountIntree mounts the file system read-only at target with the in-tree server. It needs CAP_SYS_ADMIN. A server that
// comes with an error needs its unmount.
func (f *FS) MountIntree(ctx context.Context, target string) (*Mount, error) {
	in, err := lower.MountFS(ctx, target, mountName, newRaw(f), intreeOpts)
	if in == nil {
		return nil, err
	}
	m := &Mount{f: f, in: in}
	in.Watch(f.cfg.Telemetry, &m.lost)
	return m, err
}

// Adopt continues the mount at target that another process served, from its device and state. The file system asks for
// no attach and opens no repository; the server reads no request until Start, and Abandon gives the adoption up. The
// ctx bounds the preparation and not the service. The caller keeps dev, and closes the file system when it does not start.
func Adopt(ctx context.Context, cfg Config, target string, dev *os.File, state []byte) (*FS, *Mount, error) {
	f := New(cfg)
	r := newRaw(f)
	prof, err := r.restore(ctx, state)
	if err == nil {
		var in *lower.Intree
		if in, err = lower.AdoptFSHeld(target, r, intreeOpts, dev, prof); err == nil {
			return f, &Mount{f: f, in: in}, nil
		}
	}
	f.Close()
	return nil, nil, err
}

func (m *Mount) Start() {
	m.in.Start()
	m.in.Watch(m.f.cfg.Telemetry, &m.lost)
}

// Lost reports whether the server ended while the mount was in use.
func (m *Mount) Lost() bool { return m.lost.Load() }

func (m *Mount) Abandon() error { return m.in.Abandon() }

func (m *Mount) Unmount() error { return m.in.Unmount() }

func (m *Mount) UnmountUnused(by time.Time) error { return m.in.UnmountUnused(by) }

func (m *Mount) WaitEnd() { m.in.WaitEnd() }

// Settle returns when no attach asks the control plane or opens a repository, or with an error when ctx ends.
func (m *Mount) Settle(ctx context.Context) error { return m.f.settle(ctx) }

// Export is a drained mount. Exactly one of Rollback and Done ends it.
type Export struct {
	m   *Mount
	x   *lower.Exported
	dev *os.File
}

// Export drains the mount for a takeover. An attach that waits between two calls makes no further call until Rollback,
// and a lookup that waits for it answers EAGAIN; an attach in a call ends that call first. A failure makes this process
// serve again.
func (m *Mount) Export(ctx context.Context) (*Export, error) {
	m.f.setMoving(true)
	x, err := m.in.Export(ctx)
	if err != nil {
		m.f.setMoving(false)
		return nil, err
	}
	e := &Export{m: m, x: x}
	fd, err := unix.FcntlInt(uintptr(x.FD()), unix.F_DUPFD_CLOEXEC, 3)
	if err != nil {
		return nil, errors.Join(err, e.Rollback())
	}
	e.dev = os.NewFile(uintptr(fd), "/dev/fuse")
	return e, nil
}

// Item is what the new process needs for Adopt.
func (e *Export) Item() lower.GroupItem {
	return lower.GroupItem{Files: []*os.File{e.dev}, State: e.x.State()}
}

// Rollback makes this process serve the mount again.
func (e *Export) Rollback() error {
	_ = e.dev.Close()
	err := e.x.Rollback()
	e.m.f.setMoving(false)
	return err
}

// Done ends the service of this process and closes the trees, which gives the node cache up. It unmounts nothing.
func (e *Export) Done() error {
	_ = e.dev.Close()
	err := e.x.Done()
	e.m.f.Close()
	return err
}
