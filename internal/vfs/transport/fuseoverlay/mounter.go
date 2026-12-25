//go:build linux

package fuseoverlay

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"

	"go.majorcontext.com/motte/internal/layerrow"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/eintr"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/upperdir"
)

type mounter interface {
	// probe checks that the process reads trusted.* attributes on the file system of the upper directory.
	probe(upper string) error
	// openLower opens the commit of cfg as a read-only lower layer.
	openLower(ctx context.Context, cfg lower.Config) (lowerLayer, error)
	// layerRow reads the row of a workspace layer from the store of cfg, or answers layerrow.ErrNotFound.
	layerRow(ctx context.Context, cfg lower.Config, key string) (layerrow.Row, error)
	// layersByBase reads the rows of the layers with the base key from the store of cfg, most recently used first.
	layersByBase(ctx context.Context, cfg lower.Config, base string) ([]layerrow.Row, error)
	mountOverlay(target, options string) error
	bindReadOnly(src, dst string) error
	unmount(target string, flags int) error
	mounts() ([]mountEntry, error)
	// ownMounts reads the mount table of this process's mount namespace.
	ownMounts() ([]mountEntry, error)
	// mountsOf reads the mount table of the namespace of a process.
	mountsOf(pid int) ([]mountEntry, error)
	copyMounts(p Predecessor, dirs []string) (attached []string, err error)
}

// lowerLayer is the VFS of an overlay volume and its FUSE mount.
type lowerLayer interface {
	mount(ctx context.Context, dir string) error
	// unmount shares by among the lowers of one volume (lower.Intree.UnmountUnused), and detaches a mount that stays busy,
	// so the caller has shown that nothing uses it. An error leaves the lower to a retry.
	unmount(by time.Time) error
	// lost reports whether the server ended while the mount was in use.
	lost() bool
	close()
	workspace() ctl.Workspace
	// readFile reads a regular file of the commit, and time is the commit time. Layers declare their input files in it.
	readFile(ctx context.Context, name string) ([]byte, error)
	time() time.Time
	// canExport answers ErrNoExport, before any drain, when the lower cannot go to another process.
	canExport() error
	export(ctx context.Context) (lowerExport, error)
	// adopt serves the mount at l.Dir from the descriptors and the state of l, and reads no request until start.
	adopt(ctx context.Context, l Lower) (heldLower, error)
}

type osMounter struct{ intree bool }

func (osMounter) probe(upper string) error { return upperdir.ProbeTrustedBeside(upper) }

func (m osMounter) openLower(ctx context.Context, cfg lower.Config) (lowerLayer, error) {
	v, err := lower.New(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &fuseLower{v: v, intree: m.intree, tel: cfg.Telemetry}, nil
}

func (osMounter) layerRow(ctx context.Context, cfg lower.Config, key string) (layerrow.Row, error) {
	st, ok := cfg.Store.(interface {
		Layer(ctx context.Context, key string) (layerrow.Row, error)
	})
	if !ok {
		return layerrow.Row{}, errors.New("the store of the mount has no layers")
	}
	return st.Layer(ctx, key)
}

func (osMounter) layersByBase(ctx context.Context, cfg lower.Config, base string) ([]layerrow.Row, error) {
	st, ok := cfg.Store.(interface {
		LayersByBase(ctx context.Context, base string) ([]layerrow.Row, error)
	})
	if !ok {
		return nil, errors.New("the store of the mount has no layers")
	}
	return st.LayersByBase(ctx, base)
}

func (osMounter) mountOverlay(target, options string) error {
	return eintr.Do(func() error { return syscall.Mount("overlay", target, "overlay", 0, options) })
}

func (osMounter) bindReadOnly(src, dst string) error {
	if err := eintr.Do(func() error { return syscall.Mount(src, dst, "", syscall.MS_BIND, "") }); err != nil {
		return fmt.Errorf("bind %s: %w", dst, err)
	}
	if err := eintr.Do(func() error {
		return syscall.Mount("", dst, "", syscall.MS_BIND|syscall.MS_REMOUNT|syscall.MS_RDONLY|syscall.MS_NOSUID|syscall.MS_NODEV, "")
	}); err != nil {
		_ = eintr.Do(func() error { return syscall.Unmount(dst, syscall.MNT_DETACH) })
		return fmt.Errorf("remount %s read only: %w", dst, err)
	}
	return nil
}

func (osMounter) unmount(target string, flags int) error {
	return eintr.Do(func() error { return syscall.Unmount(target, flags) })
}

func (osMounter) mounts() ([]mountEntry, error) { return hostMounts("/proc") }

func (osMounter) ownMounts() ([]mountEntry, error) {
	b, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return nil, err
	}
	return parseMountinfo(string(b))
}

// CheckHostPID refuses to run the overlay mode unless the process shares the PID namespace of the node and has a
// mount namespace of its own. Without the PID namespace the scan of other pods finds nothing and a stale overlay of a
// running pod goes unseen. readlink is os.Readlink in production.
func CheckHostPID(readlink func(string) (string, error)) error {
	ns := func(path string) string { s, _ := readlink(path); return s }
	pid1, pidSelf := ns("/proc/1/ns/pid"), ns("/proc/self/ns/pid")
	mnt1, mntSelf := ns("/proc/1/ns/mnt"), ns("/proc/self/ns/mnt")
	if pid1 == "" || pid1 != pidSelf || mnt1 == "" || mnt1 == mntSelf {
		return errors.New("overlay mode needs the PID namespace of the node and a mount namespace of its own: run the pod with hostPID: true")
	}
	return nil
}

type fuseLower struct {
	v      *lower.VFS
	srv    *fuse.Server
	intree bool
	in     intreeMount
	tel    tel.Telemetry
	log    string
	dir    string
	dead   atomic.Bool
}

func (l *fuseLower) lost() bool { return l.dead.Load() }

func (l *fuseLower) mount(ctx context.Context, dir string) error {
	if l.intree {
		return l.mountIntree(ctx, dir)
	}
	srv, err := l.v.MountFUSE(ctx, dir, lower.MountOpts{DefaultPermission: true, DirectMount: true})
	if err != nil {
		if srv != nil {
			_ = srv.Unmount()
		}
		return err
	}
	l.srv, l.dir = srv, dir
	return nil
}

func (l *fuseLower) unmount(by time.Time) error {
	if l.in != nil {
		return l.in.UnmountUnused(by)
	}
	err := l.srv.Unmount()
	if err != nil && (osMounter{}).unmount(l.dir, syscall.MNT_DETACH) == nil {
		return nil
	}
	return err
}

func (l *fuseLower) close() {
	if l.log != "" {
		_ = os.Remove(l.log)
	}
	l.v.Close()
}

func (l *fuseLower) workspace() ctl.Workspace { return l.v }

func (l *fuseLower) readFile(ctx context.Context, name string) ([]byte, error) {
	return l.v.ReadFile(ctx, name)
}

func (l *fuseLower) time() time.Time { return l.v.Time() }
