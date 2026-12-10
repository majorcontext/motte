//go:build linux

package lower

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"go.majorcontext.com/motte/internal/vfs/nodeid"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

type MountOpts struct {
	TTL               time.Duration
	Debug             bool
	DefaultPermission bool
	DirectMount       bool
	// Bridge selects the FUSE server: BridgeRaw, the default, or BridgeFS, the go-fuse node bridge.
	Bridge string
}

const (
	BridgeRaw = "raw"
	BridgeFS  = "fs"
)

// MountFUSE mounts v at mnt through the host kernel FUSE.
func (v *VFS) MountFUSE(ctx context.Context, mnt string, o MountOpts) (*fuse.Server, error) {
	ctx, span := v.tel.Start(ctx, "vfs.mount", attribute.Bool("direct", o.DirectMount))
	srv, err := v.mountFUSE(mnt, o)
	if err != nil {
		v.tel.LogError(ctx, "vfs.mount failed", err)
	}
	tel.Finish(span, err)
	return srv, err
}

func (v *VFS) mountFUSE(mnt string, o MountOpts) (*fuse.Server, error) {
	if o.TTL == 0 {
		o.TTL = time.Hour
	}
	ttl := o.TTL
	if o.Bridge == "" {
		o.Bridge = v.cfg.Bridge
	}
	if o.Bridge != "" && o.Bridge != BridgeRaw && o.Bridge != BridgeFS {
		return nil, fmt.Errorf("vfs: unknown FUSE bridge %q", o.Bridge)
	}
	opts := &fs.Options{
		MountOptions: fuse.MountOptions{
			AllowOther: true, FsName: "motte-vfs", Name: "motte-vfs", Debug: o.Debug,
			MaxWrite: 1 << 20, MaxReadAhead: 1 << 20, MaxBackground: 64, DirectMount: o.DirectMount,
		},
		EntryTimeout: &ttl, AttrTimeout: &ttl, NegativeTimeout: &ttl,
	}
	if o.DefaultPermission {
		opts.Options = append(opts.Options, "default_permissions")
	}
	if o.DirectMount {
		opts.DirectMountStrict = true
		opts.DirectMountFlags = syscall.MS_NOSUID | syscall.MS_NODEV | syscall.MS_RDONLY
	} else {
		opts.Options = append(opts.Options, "ro")
	}
	if o.Bridge == BridgeFS {
		return fs.Mount(mnt, v.Root(), opts)
	}
	raw, txn, err := v.newRaw(ttl)
	if err != nil {
		return nil, err
	}
	srv, err := fuse.NewServer(raw, mnt, &opts.MountOptions)
	if err != nil {
		txn.rollback()
		return nil, err
	}
	go srv.Serve()
	if err := srv.WaitMount(); err != nil {
		return nil, txn.stop(srv, err)
	}
	txn.commit()
	return srv, nil
}

// logTxn is the node log of one mount attempt.
type logTxn struct {
	v    *VFS
	l    *nodeid.FileLog
	path string
	key  string
}

// newRaw makes the bridge of one connection. The mount creates its node log and never touches a file that exists: a
// path that exists is refused, and the caller retires an old log itself, when it knows that the connection is over.
// The VFS owns the path from here until Close, so another VFS of this process, whatever name of the directory it uses,
// is refused. A process that exits before the mount completes leaves its new file behind, and the next mount refuses it
// until the caller retires it; a file made at its final name needs no rename that could replace a live log.
func (v *VFS) newRaw(ttl time.Duration) (*rawFS, *logTxn, error) {
	if v.cfg.NodeLog == "" {
		return newRawFS(v, ttl, nil), &logTxn{}, nil
	}
	abs, err := filepath.Abs(v.cfg.NodeLog)
	if err != nil {
		return nil, nil, err
	}
	dir, err := filepath.EvalSymlinks(filepath.Dir(abs))
	if err != nil {
		return nil, nil, err
	}
	key := filepath.Join(dir, filepath.Base(abs))
	v.logMu.Lock()
	defer v.logMu.Unlock()
	switch v.logState {
	case logClosed:
		return nil, nil, errors.New("vfs: the VFS is closed")
	case logIdle:
	default:
		return nil, nil, errors.New("vfs: this VFS already serves a connection with a node log")
	}
	nodeLogOwners.Lock()
	defer nodeLogOwners.Unlock()
	if _, taken := nodeLogOwners.paths[key]; taken {
		return nil, nil, fmt.Errorf("vfs: node log %s belongs to a connection that is still open", key)
	}
	h := nodeid.Header{Salt: v.cfg.InodeSalt}
	copy(h.Base[:], v.base[:])
	if _, err := rand.Read(h.Key[:]); err != nil {
		return nil, nil, err
	}
	l, err := nodeid.CreateFileLog(key, h)
	if errors.Is(err, os.ErrExist) {
		return nil, nil, fmt.Errorf("vfs: node log %s exists; the caller retires it", key)
	}
	if err != nil {
		return nil, nil, err
	}
	v.logState = logMounting
	nodeLogOwners.paths[key] = v
	return newRawFS(v, ttl, l), &logTxn{v: v, l: l, path: key, key: key}, nil
}

// rollback discards the log of an attempt whose server never ran or has stopped, and lets the VFS try again.
func (t *logTxn) rollback() {
	if t.l == nil {
		return
	}
	_ = t.l.Close()
	_ = os.Remove(t.path)
	nodeLogOwners.Lock()
	delete(nodeLogOwners.paths, t.key)
	nodeLogOwners.Unlock()
	t.v.logMu.Lock()
	t.v.logState = logIdle
	t.v.logCondLocked().Broadcast()
	t.v.logMu.Unlock()
}

// commit gives the log of a mount that worked to the VFS, which closes it with Close.
func (t *logTxn) commit() {
	if t.l == nil {
		return
	}
	t.v.logMu.Lock()
	t.v.nodeLog = t.l
	t.v.logState = logServing
	t.v.logCondLocked().Broadcast()
	t.v.logMu.Unlock()
}

// leak keeps the log and its path for the life of the process: the server may still run, and Close must not close a
// log under it.
func (t *logTxn) leak() {
	if t.l == nil {
		return
	}
	t.v.logMu.Lock()
	t.v.logLeaked = true
	t.v.logState = logServing
	t.v.logCondLocked().Broadcast()
	t.v.logMu.Unlock()
}

// stop ends the server of a failed attempt before it disposes of the log that the server can still write.
func (t *logTxn) stop(srv *fuse.Server, cause error) error {
	if err := srv.Unmount(); err != nil {
		t.leak()
		return errors.Join(cause, err)
	}
	t.rollback()
	return cause
}
