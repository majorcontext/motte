//go:build linux && (amd64 || arm64)

package lower

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/eintr"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

type serving struct {
	done chan struct{}
	err  error
}

// Movable is a file system whose mount Export can move to another process.
type Movable interface {
	fuse.RawFileSystem
	// CheckMove refuses, before the drain, what a takeover cannot carry.
	CheckMove() error
	// MoveState returns what the new process needs besides the device. It runs after the drain, so no request changes
	// the file system meanwhile, and it stops with ctx.
	MoveState(ctx context.Context, prof fuse.Profile) ([]byte, error)
	// Moved says that another process serves the mount, so nothing that it uses may be removed.
	Moved()
}

// Intree is a raw-bridge mount that the in-tree resumable server serves; the node bridge has no such mount. It needs root, because it mounts the device that it
// opened. Handoff replaces the server and keeps the bridge, so node ids and handles do not change.
type Intree struct {
	mnt  string
	mopt fuse.MountOptions
	fsys fuse.RawFileSystem

	mu    sync.Mutex
	srv   *fuse.Server
	run   *serving
	ended error

	ref        mountRef
	sysUnmount func(path string, flags int) error
	quiesce    func(context.Context) (int, error)
	unmounted  bool
	cond       *sync.Cond
	exporting  bool
	handedOff  bool
	held       bool
	gen        uint64
	attached   atomic.Int32
}

// MountIntree serves the mount from this process. While it serves, this process must not fork or exec with a
// descriptor of the mount open, because the child's close at exec sends a request that only this process can answer
// and a garbage collection that the fork waits for can stall the servers. DisablePoll prevents the poll deadlock of
// files that the os package opens on the mount, and nothing else. A server that comes with an error needs its unmount.
func (v *VFS) MountIntree(ctx context.Context, mnt string, o MountOpts) (*Intree, error) {
	return v.mountIntree(ctx, mnt, o, nil)
}

func checkMountPath(mnt string) error {
	if err := refuseTempOnMount(mnt); err != nil {
		return err
	}
	if err := checkMountForm(mnt); err != nil {
		return err
	}
	if fi, err := os.Lstat(mnt); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: %s", ErrMountSymlink, mnt)
	}
	return nil
}

func checkMountForm(mnt string) error {
	if strings.HasSuffix(mnt, "/") || slices.Contains(strings.Split(mnt, "/"), "..") {
		return fmt.Errorf("%w: %s", ErrMountPathForm, mnt)
	}
	return nil
}

func (v *VFS) mountIntree(ctx context.Context, mnt string, o MountOpts, wrap func(fuse.RawFileSystem) fuse.RawFileSystem) (*Intree, error) {
	if err := checkMountPath(mnt); err != nil {
		return nil, err
	}
	if o.TTL == 0 {
		o.TTL = time.Hour
	}
	raw, closeRaw, err := v.newRaw(o.TTL)
	if err != nil {
		return nil, err
	}
	var fsys fuse.RawFileSystem = raw
	if wrap != nil {
		fsys = wrap(fsys)
	}
	m, err := MountFS(ctx, mnt, "motte-vfs", fsys, o)
	if m == nil {
		if v.nodeLog != nil {
			v.nodeLog = nil
			_ = os.Remove(v.cfg.NodeLog)
		}
		closeRaw()
	}
	return m, err
}

func intreeOptions(o MountOpts) fuse.MountOptions {
	return fuse.MountOptions{MaxWrite: 1 << 20, MaxReadAhead: 1 << 20, MaxBackground: 64, Debug: o.Debug}
}

// MountFS mounts fsys read-only at mnt with the source name and the type fuse.name, and serves it from this process with
// the in-tree server. The rules of MountIntree apply.
func MountFS(ctx context.Context, mnt, name string, fsys fuse.RawFileSystem, o MountOpts) (*Intree, error) {
	if err := checkMountPath(mnt); err != nil {
		return nil, err
	}
	mopt := intreeOptions(o)
	fd, err := eintr.Value(func() (int, error) { return unix.Open("/dev/fuse", unix.O_RDWR|unix.O_NONBLOCK|unix.O_CLOEXEC, 0) })
	if err != nil {
		return nil, err
	}
	data := fmt.Sprintf("fd=%d,rootmode=40000,user_id=%d,group_id=%d,allow_other", fd, os.Getuid(), os.Getgid())
	if o.DefaultPermission {
		data += ",default_permissions"
	}
	if err := eintr.Do(func() error {
		return syscall.Mount(name, mnt, "fuse."+name, syscall.MS_NOSUID|syscall.MS_NODEV|syscall.MS_RDONLY, data)
	}); err != nil {
		unix.Close(fd)
		return nil, err
	}
	undo := func(err error) error {
		unix.Close(fd)
		return errors.Join(err, eintr.Do(func() error { return syscall.Unmount(mnt, syscall.MNT_DETACH) }))
	}
	ref, err := requireMountID(mountIDAt, mnt)
	if err != nil {
		return nil, undo(err)
	}
	srv, err := fuse.NewServerOnFD(ctx, fsys, fd, &mopt)
	if err != nil {
		return nil, undo(err)
	}
	m := &Intree{mnt: mnt, mopt: mopt, fsys: fsys, srv: srv, ref: ref}
	m.cond = sync.NewCond(&m.mu)
	m.serve()
	if err := fuse.DisablePoll(mnt); err != nil {
		return m, fmt.Errorf("switch FUSE_POLL off at %s: %w", mnt, err)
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
		m.ended = err
		return err
	}
	m.srv = srv
	m.serve()
	return nil
}

// Wait returns why the server ended: nil after an unmount, else the error of the connection, the server or a failed
// handoff; a connection that ended while the mount, found by its mount ID, stays is an error that wraps fuse.ErrDisconnected. It releases the mutex before it blocks, because Handoff holds the mutex while it swaps the run.
func (m *Intree) Wait() error {
	for {
		m.mu.Lock()
		run := m.run
		m.mu.Unlock()
		m.attached.Add(1)
		<-run.done
		m.mu.Lock()
		for m.exporting {
			m.cond.Wait()
		}
		same, handedOff := run == m.run, m.handedOff
		m.mu.Unlock()
		if handedOff {
			return nil
		}
		if same {
			m.mu.Lock()
			ended := m.ended
			m.mu.Unlock()
			if ended != nil {
				return ended
			}
			if errors.Is(run.err, fuse.ErrQuiesced) {
				return nil
			}
			if run.err == nil && !m.unmountedByUs() && m.ref.id != "" && mountListed(m.ref) {
				return fmt.Errorf("vfs: the connection ended and the mount %s stays at %s: %w", m.ref.id, m.mnt, fuse.ErrDisconnected)
			}
			return run.err
		}
	}
}

// Watch logs and counts the end of a server whose mount is still there: from then on each use of the mount answers
// ENOTCONN, and nothing else in the process waits for the server. An unmount, by this process or another one, and a
// takeover by another process are silent. The mount must serve already. lost turns true at such an end.
func (m *Intree) Watch(t tel.Telemetry, lost *atomic.Bool) {
	go func() {
		if err := m.Wait(); err != nil && !m.unmountedByUs() {
			lost.Store(true)
			lostServers.Add(1)
			t.LogError(context.Background(), "the FUSE server ended while its mount is in use", err)
		}
	}()
}

func (m *Intree) unmountedByUs() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.unmounted
}

// Unmount unmounts the mount. A server that ends with an error after the kernel unmounted is logged and not returned,
// because the unmount worked and a caller that retried with a lazy unmount would find nothing to unmount. It waits for as
// long as another mount namespace keeps the file system, because a process there can still use it. It never waits for a server that
// a failed handoff stopped, because that result is already stored. After a handoff it does nothing, because the mount
// belongs to the new process, and during an export it refuses with ErrExportInProcess.
func (m *Intree) Unmount() error {
	return m.unmount(m.kernelUnmount, func() error { <-m.run.done; return nil })
}

// UnmountUnused is Unmount for a caller that may end the service to every process that still uses the file system, in any
// mount namespace, because no process does or because it can lose nothing: it
// detaches a mount that stays busy, and at by it ends the server that another namespace still keeps. Mounts that end together share by and the UnmountDrain after it,
// so their number multiplies neither. The result is nil only when the server ended. ErrServerRuns means that the mount is gone,
// and a retry goes on with the server and never unmounts again.
func (m *Intree) UnmountUnused(by time.Time) error {
	return m.unmount(m.detach, func() error {
		if m.endsBy(by) {
			return nil
		}
		return m.cutOff(by.Add(UnmountDrain))
	})
}

// WaitEnd returns when the server ended, after an unmount that failed. It never unmounts, because the path can have a new
// mount.
func (m *Intree) WaitEnd() {
	if !m.unmountedByUs() {
		_ = m.Wait()
		return
	}
	for m.UnmountUnused(time.Now()) != nil {
		time.Sleep(UnmountRetry)
	}
}

func (m *Intree) unmount(gone, end func() error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.handedOff {
		return nil
	}
	if m.exporting {
		return ErrExportInProcess
	}
	if !m.unmounted {
		if err := gone(); err != nil {
			return err
		}
		m.unmounted = true
	}
	if err := end(); err != nil {
		return fmt.Errorf("%w: %w", ErrServerRuns, err)
	}
	if m.run.err != nil && !errors.Is(m.run.err, fuse.ErrQuiesced) {
		slog.Warn("the FUSE server ended with an error after the mount was unmounted", "mnt", m.mnt, "error", m.run.err.Error())
	}
	return nil
}

func (m *Intree) endsBy(by time.Time) bool {
	t := time.NewTimer(time.Until(by))
	defer t.Stop()
	select {
	case <-m.run.done:
		return true
	case <-t.C:
	}
	select {
	case <-m.run.done:
		return true
	default:
		return false
	}
}

// endingGrace is the time for a server that refuses a quiesce because its connection has just ended.
const endingGrace = 100 * time.Millisecond

// cutOff ends the server of a mount that is gone here while another namespace keeps the file system. The caller
// allowed that a process there gets ENOTCONN. A server whose drain fails serves on, which is an error.
func (m *Intree) cutOff(by time.Time) error {
	quiesce := m.quiesce
	if quiesce == nil {
		quiesce = m.srv.Quiesce
	}
	ctx, cancel := context.WithDeadline(context.Background(), by)
	defer cancel()
	fd, err := quiesce(ctx)
	if err != nil {
		if grace := time.Now().Add(endingGrace); m.endsBy(slices.MinFunc([]time.Time{grace, by}, time.Time.Compare)) {
			return nil
		}
		return fmt.Errorf("the mount %s is gone and its FUSE server did not end: %w", m.mnt, err)
	}
	_ = unix.Close(fd)
	<-m.run.done
	m.fsys.OnUnmount()
	slog.Warn("another mount namespace keeps the file system of a mount that is gone here, so its FUSE server was ended", "mnt", m.mnt)
	return nil
}

// kernelUnmount unmounts with the retries of fuse.Server.Unmount for a mount that the kernel still counts as busy: five
// tries with a pause d that starts at 5 ms and grows as d = 2d + 5 ms, as in go-fuse.
func (m *Intree) kernelUnmount() error {
	var err error
	delay := time.Duration(0)
	for try := range 5 {
		if err = m.umount2(0); !errors.Is(err, syscall.EBUSY) || try == 4 {
			return err
		}
		delay = 2*delay + 5*time.Millisecond
		time.Sleep(delay)
	}
	return err
}

func (m *Intree) detach() error {
	return detach(m.kernelUnmount, func() error { return m.umount2(syscall.MNT_DETACH) })
}

func (m *Intree) umount2(flags int) error {
	unmount := m.sysUnmount
	if unmount == nil {
		unmount = syscall.Unmount
	}
	return eintr.Do(func() error { return unmount(m.mnt, flags) })
}
