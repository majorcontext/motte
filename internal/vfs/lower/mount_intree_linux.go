//go:build linux && (amd64 || arm64)

package lower

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

type serving struct {
	done chan struct{}
	err  error
}

// Intree is a raw-bridge mount that the in-tree resumable server serves; the node bridge has no such mount. It needs root, because it mounts the device that it
// opened. Handoff replaces the server and keeps the bridge, so node ids and handles do not change.
type Intree struct {
	mnt  string
	mopt fuse.MountOptions
	fsys fuse.RawFileSystem

	mu  sync.Mutex
	srv *fuse.Server
	run *serving
}

// MountIntree serves the mount from this process. While it serves, this process must not fork or exec with a
// descriptor of the mount open, because the child's close at exec sends a request that only this process can answer
// and a garbage collection that the fork waits for can stall the servers. DisablePoll prevents the poll deadlock of
// files that the os package opens on the mount, and nothing else.
func (v *VFS) MountIntree(ctx context.Context, mnt string, o MountOpts) (*Intree, error) {
	return v.mountIntree(ctx, mnt, o, nil)
}

func (v *VFS) mountIntree(ctx context.Context, mnt string, o MountOpts, wrap func(fuse.RawFileSystem) fuse.RawFileSystem) (*Intree, error) {
	if err := refuseTempOnMount(mnt); err != nil {
		return nil, err
	}
	if o.TTL == 0 {
		o.TTL = time.Hour
	}
	var fsys fuse.RawFileSystem = newRawFS(v, o.TTL, nil)
	if wrap != nil {
		fsys = wrap(fsys)
	}
	mopt := fuse.MountOptions{MaxWrite: 1 << 20, MaxReadAhead: 1 << 20, MaxBackground: 64, Debug: o.Debug}
	fd, err := unix.Open("/dev/fuse", unix.O_RDWR|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	data := fmt.Sprintf("fd=%d,rootmode=40000,user_id=%d,group_id=%d,allow_other", fd, os.Getuid(), os.Getgid())
	if o.DefaultPermission {
		data += ",default_permissions"
	}
	if err := syscall.Mount("motte-vfs", mnt, "fuse", syscall.MS_NOSUID|syscall.MS_NODEV|syscall.MS_RDONLY, data); err != nil {
		unix.Close(fd)
		return nil, err
	}
	srv, err := fuse.NewServerOnFD(ctx, fsys, fd, &mopt)
	if err != nil {
		unix.Close(fd)
		return nil, errors.Join(err, syscall.Unmount(mnt, syscall.MNT_DETACH))
	}
	m := &Intree{mnt: mnt, mopt: mopt, fsys: fsys, srv: srv}
	m.serve()
	if err := fuse.DisablePoll(mnt); err != nil {
		return nil, errors.Join(err, m.Unmount())
	}
	return m, nil
}

func (m *Intree) serve() {
	run, srv := &serving{done: make(chan struct{})}, m.srv
	m.run = run
	go func() {
		run.err = srv.ServeFD()
		close(run.done)
	}()
}

// Handoff replaces the server over the same connection and the same bridge, in this process. It drains the old server,
// then resumes on a duplicate of the device descriptor with no second FUSE_INIT. A drain that does not finish, because
// the context ended or the watcher could not start, leaves the old server serving; a drain that the end of the
// connection interrupts reports that end. A failure after the drain releases the bridge and closes the last reference
// to the device, which aborts the connection: queued requests get ECONNABORTED, later ones ENOTCONN, and the caller
// unmounts. Callers must not open files of the new mount in this process until MountIntree returns.
func (m *Intree) Handoff(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	fd, err := m.srv.Quiesce(ctx)
	if err != nil {
		return err
	}
	<-m.run.done
	srv, err := fuse.ResumeServerOnFD(m.fsys, fd, m.srv.Profile(), &m.mopt)
	if err != nil {
		unix.Close(fd)
		m.fsys.OnUnmount()
		return err
	}
	m.srv = srv
	m.serve()
	return nil
}

// Unmount unmounts the mount and returns the result of the server that ended with it. It never waits for a server that
// a failed handoff stopped, because that result is already stored.
func (m *Intree) Unmount() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := syscall.Unmount(m.mnt, 0); err != nil {
		return err
	}
	<-m.run.done
	if errors.Is(m.run.err, fuse.ErrQuiesced) {
		return nil
	}
	return m.run.err
}
