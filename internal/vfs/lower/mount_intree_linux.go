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

// Intree is a mount that the in-tree resumable server serves. It needs root, because it mounts the device it
// opened, and a node log, because a later server rebuilds its ids from it.
type Intree struct {
	v    *VFS
	mnt  string
	ttl  time.Duration
	mopt fuse.MountOptions
	wrap func(fuse.RawFileSystem) fuse.RawFileSystem

	mu     sync.Mutex
	srv    *fuse.Server
	raw    *rawFS
	served chan error
}

func (v *VFS) MountIntree(ctx context.Context, mnt string, o MountOpts) (*Intree, error) {
	return v.mountIntree(ctx, mnt, o, nil)
}

func (v *VFS) mountIntree(ctx context.Context, mnt string, o MountOpts, wrap func(fuse.RawFileSystem) fuse.RawFileSystem) (*Intree, error) {
	if v.cfg.NodeLog == "" {
		return nil, errors.New("lower: the in-tree server needs a node log")
	}
	if o.TTL == 0 {
		o.TTL = time.Hour
	}
	mopt := fuse.MountOptions{MaxWrite: 1 << 20, MaxReadAhead: 1 << 20, MaxBackground: 64, Debug: o.Debug, DisableSplice: true}
	raw, closeLog, err := v.newRaw(o.TTL)
	if err != nil {
		return nil, err
	}
	fd, err := unix.Open("/dev/fuse", unix.O_RDWR|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		closeLog()
		return nil, err
	}
	data := fmt.Sprintf("fd=%d,rootmode=40000,user_id=%d,group_id=%d,allow_other", fd, os.Getuid(), os.Getgid())
	if o.DefaultPermission {
		data += ",default_permissions"
	}
	if err := syscall.Mount("motte-vfs", mnt, "fuse", syscall.MS_NOSUID|syscall.MS_NODEV|syscall.MS_RDONLY, data); err != nil {
		unix.Close(fd)
		closeLog()
		return nil, err
	}
	m := &Intree{v: v, mnt: mnt, ttl: o.TTL, mopt: mopt, raw: raw, wrap: wrap}
	srv, err := fuse.NewServerOnFD(ctx, m.serving(raw), fd, &mopt)
	if err != nil {
		unix.Close(fd)
		syscall.Unmount(mnt, syscall.MNT_DETACH)
		closeLog()
		return nil, err
	}
	m.srv = srv
	m.serve()
	return m, nil
}

func (m *Intree) serving(raw *rawFS) fuse.RawFileSystem {
	if m.wrap != nil {
		return m.wrap(raw)
	}
	return raw
}

func (m *Intree) serve() {
	m.served = make(chan error, 1)
	srv, served := m.srv, m.served
	go func() { served <- srv.ServeFD() }()
}

// Handoff replaces the server and the bridge with new ones over the same connection, in this process. It drains the
// old server, hands the node log over, and resumes on the same device descriptor with no second FUSE_INIT. A failure
// after the old bridge was released leaves the mount without a server; the caller unmounts it.
func (m *Intree) Handoff(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	fd, err := m.srv.Quiesce(ctx)
	if err != nil {
		return err
	}
	if err := <-m.served; !errors.Is(err, fuse.ErrQuiesced) {
		unix.Close(fd)
		return fmt.Errorf("lower: old server ended with %v", err)
	}
	profile := m.srv.Profile()
	h, err := m.raw.release(ctx)
	if err != nil {
		unix.Close(fd)
		return err
	}
	raw, err := m.v.resumeRaw(m.v.cfg.NodeLog, m.ttl, h)
	if err != nil {
		unix.Close(fd)
		return err
	}
	srv, err := fuse.ResumeServerOnFD(m.serving(raw), fd, profile, &m.mopt)
	if err != nil {
		unix.Close(fd)
		return err
	}
	m.srv, m.raw = srv, raw
	m.serve()
	return nil
}

// Unmount unmounts the mount and waits for the server to end.
func (m *Intree) Unmount() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := syscall.Unmount(m.mnt, 0); err != nil {
		return err
	}
	return <-m.served
}
