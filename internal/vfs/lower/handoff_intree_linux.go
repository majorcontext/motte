//go:build linux && (amd64 || arm64)

package lower

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/nodeid"
)

var (
	ErrExportEnded     = errors.New("vfs: the export has ended or is not the current one")
	ErrExportInProcess = errors.New("vfs: the mount is being exported")
)

// Exported is a server that Export drained and parked: the connection is quiet, and the device descriptor is the only
// way to serve it. Exactly one of Rollback and Done ends it.
type Exported struct {
	m     *Intree
	gen   uint64
	fd    int
	state []byte
}

// FD is the device descriptor, for the transfer. It stays open until Rollback or Done.
func (e *Exported) FD() int { return e.fd }

func (e *Exported) State() []byte { return e.state }

// CheckMove refuses a bridge that has no node log or holds more handles than the state can carry.
func (b *rawFS) CheckMove() error {
	if b.logf == nil {
		return ErrHandoffNoLog
	}
	return b.checkFiles()
}

func (b *rawFS) checkFiles() error {
	b.mu.Lock()
	files := len(b.files)
	b.mu.Unlock()
	if files*20+256 > maxHandoffBlob {
		return fmt.Errorf("%w: %d handles", ErrHandoffTooLarge, files)
	}
	return nil
}

func (b *rawFS) MoveState(_ context.Context, prof fuse.Profile) ([]byte, error) {
	s, err := b.snapshot(prof)
	if err != nil {
		return nil, err
	}
	return s.marshal()
}

func (b *rawFS) Moved() { b.v.logHandedOff.Store(true) }

// Export is the first half of a handoff to another process. It drains the server, as Handoff does, and takes the state
// of the file system. It refuses before the drain what CheckMove refuses, and it resumes serving itself when anything
// fails after the drain. Wait does not return while an Exported is open.
func (m *Intree) Export(ctx context.Context) (*Exported, error) {
	b, ok := m.fsys.(Movable)
	if !ok {
		return nil, ErrHandoffNoLog
	}
	if err := b.CheckMove(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.exporting || m.handedOff || m.ended != nil {
		return nil, errors.New("vfs: the mount cannot be exported")
	}
	prof := m.srv.Profile()
	fd, err := m.srv.Quiesce(ctx)
	if err != nil {
		return nil, err
	}
	<-m.run.done
	m.gen++
	e := &Exported{m: m, gen: m.gen, fd: fd}
	if e.state, err = b.MoveState(ctx, prof); err != nil {
		return nil, errors.Join(err, m.resumeLocked(fd))
	}
	m.exporting = true
	return e, nil
}

// Rollback makes this process serve the connection again. A failure releases the bridge and closes the device, as a
// failed Handoff does.
func (e *Exported) Rollback() error {
	m := e.m
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.exporting || m.gen != e.gen {
		return ErrExportEnded
	}
	m.exporting = false
	defer m.cond.Broadcast()
	return m.resumeLocked(e.fd)
}

// Done ends this process's service after the new process serves: it releases the file handles of the bridge (their pins
// and blob descriptors), closes the device descriptor, and Wait returns nil. It never unmounts, and it never closes the
// node log, which the new process appends to.
func (e *Exported) Done() error {
	m := e.m
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.exporting || m.gen != e.gen {
		return ErrExportEnded
	}
	m.exporting, m.handedOff = false, true
	if b, ok := m.fsys.(Movable); ok {
		b.Moved()
	}
	m.cond.Broadcast()
	m.fsys.OnUnmount()
	return unix.Close(e.fd)
}

func (m *Intree) resumeLocked(fd int) error {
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

// AdoptIntree is the second half of a handoff: it serves the mount at mnt, which another process served, from the
// device descriptor, the node log and the state that the old process sent. It refuses a state of another version, a
// log that is not the one that the state was made from, and a damaged log, before it reads a request. It starts no
// FUSE_INIT. The caller keeps ownership of dev and log and closes them after it returns; the server holds descriptors of
// its own. It refuses a log whose base tree or inode salt differs from this VFS, because the node ids would name other
// objects.
func (v *VFS) AdoptIntree(ctx context.Context, mnt string, o MountOpts, dev, log *os.File, state []byte) (*Intree, error) {
	m, err := v.AdoptIntreeHeld(ctx, mnt, o, dev, log, state, nil)
	if err != nil {
		return nil, err
	}
	m.Start()
	return m, nil
}

// AdoptIntreeHeld is AdoptIntree without the start: the server reads no request until Start, and Abandon gives up the
// adoption. pre, when not nil and made from the same log, spares the replay of the records that it holds. ctx
// bounds the preparation (the replay of the log, the checks) and not the service.
func (v *VFS) AdoptIntreeHeld(ctx context.Context, mnt string, o MountOpts, dev, log *os.File, state []byte, pre *PreReplay) (*Intree, error) {
	if err := ctx.Err(); err != nil {
		return nil, context.Cause(ctx)
	}
	if err := checkMountForm(mnt); err != nil {
		return nil, err
	}
	s, err := parseHandoffState(state)
	if err != nil {
		return nil, err
	}
	l, tbl, err := v.adoptLogCtx(ctx, log, s, pre)
	if err != nil {
		return nil, err
	}
	if o.TTL == 0 {
		o.TTL = time.Hour
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(context.Cause(ctx), l.Release())
	}
	b := newRawFS(v, o.TTL, nil)
	if err := b.restore(s, tbl, l); err != nil {
		return nil, errors.Join(err, l.Release())
	}
	m, err := AdoptFSHeld(mnt, b, o, dev, s.Profile)
	if err != nil {
		return nil, errors.Join(err, l.Release())
	}
	v.nodeLog = l
	return m, nil
}

// AdoptFSHeld serves the mount at mnt, which another process served, with fsys from the device descriptor and the
// recorded FUSE_INIT. The server reads no request until Start, and Abandon gives the adoption up. The caller keeps dev.
func AdoptFSHeld(mnt string, fsys Movable, o MountOpts, dev *os.File, prof fuse.Profile) (*Intree, error) {
	if err := checkMountForm(mnt); err != nil {
		return nil, err
	}
	ref, err := requireMountID(mountIDAt, mnt)
	if err != nil {
		return nil, err
	}
	fd, err := unix.FcntlInt(dev.Fd(), unix.F_DUPFD_CLOEXEC, 3)
	if err != nil {
		return nil, err
	}
	mopt := intreeOptions(o)
	srv, err := fuse.ResumeServerOnFD(fsys, fd, prof, &mopt)
	if err != nil {
		unix.Close(fd)
		return nil, err
	}
	m := &Intree{mnt: mnt, mopt: mopt, fsys: fsys, srv: srv, ref: ref, held: true}
	m.cond = sync.NewCond(&m.mu)
	return m, nil
}

// Start begins to serve an adoption that AdoptIntreeHeld made.
func (m *Intree) Start() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.held {
		m.held = false
		m.serve()
	}
}

// Abandon gives up an adoption that was not started: it closes the device and releases the node log without cutting
// it, because the old process serves again and appends to it. It does nothing after Start.
func (m *Intree) Abandon() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.held {
		return nil
	}
	m.held = false
	if b, ok := m.fsys.(Movable); ok {
		b.Moved()
	}
	return m.srv.CloseFD()
}

func (v *VFS) adoptLog(log *os.File, s *handoffState, pre *PreReplay) (*nodeid.FileLog, *nodeid.Table, error) {
	return v.adoptLogCtx(context.Background(), log, s, pre)
}

func (v *VFS) adoptLogCtx(ctx context.Context, log *os.File, s *handoffState, pre *PreReplay) (*nodeid.FileLog, *nodeid.Table, error) {
	fd, err := unix.FcntlInt(log.Fd(), unix.F_DUPFD_CLOEXEC, 3)
	if err != nil {
		return nil, nil, err
	}
	f := os.NewFile(uintptr(fd), log.Name())
	l, tbl, err := adoptNodeLogCtx(ctx, f, s, pre)
	if err != nil {
		return nil, nil, err
	}
	if h := l.Header(); !bytes.Equal(h.Base[:], v.base[:]) || h.Salt != v.cfg.InodeSalt {
		return nil, nil, errors.Join(fmt.Errorf("%w: the log was made for another tree or inode salt", ErrHandoffLog), l.Release())
	}
	return l, tbl, nil
}
