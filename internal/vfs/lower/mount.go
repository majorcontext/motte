//go:build linux

package lower

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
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
	// Bridge selects the FUSE server: BridgeFS, the default, or BridgeRaw.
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

// bridgeOf picks the FUSE server: the mount option, else the configuration, else the node bridge.
func bridgeOf(opt, cfg string) (string, error) {
	b := opt
	if b == "" {
		b = cfg
	}
	switch b {
	case "":
		return BridgeFS, nil
	case BridgeRaw, BridgeFS:
		return b, nil
	}
	return "", fmt.Errorf("vfs: unknown FUSE bridge %q", b)
}

func (v *VFS) mountFUSE(mnt string, o MountOpts) (*fuse.Server, error) {
	if o.TTL == 0 {
		o.TTL = time.Hour
	}
	ttl := o.TTL
	bridge, err := bridgeOf(o.Bridge, v.cfg.Bridge)
	if err != nil {
		return nil, err
	}
	o.Bridge = bridge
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
	raw, closeLog, err := v.newRaw(ttl)
	if err != nil {
		return nil, err
	}
	srv, err := fuse.NewServer(raw, mnt, &opts.MountOptions)
	if err != nil {
		closeLog()
		return nil, err
	}
	go srv.Serve()
	if err := srv.WaitMount(); err != nil {
		closeLog()
		return nil, err
	}
	return srv, nil
}

func (v *VFS) newRaw(ttl time.Duration) (*rawFS, func(), error) {
	if v.cfg.NodeLog == "" {
		return newRawFS(v, ttl, nil), func() {}, nil
	}
	h := nodeid.Header{Salt: v.cfg.InodeSalt}
	copy(h.Base[:], v.base[:])
	if _, err := rand.Read(h.Key[:]); err != nil {
		return nil, nil, err
	}
	_ = os.Remove(v.cfg.NodeLog)
	l, err := nodeid.CreateFileLog(v.cfg.NodeLog, h)
	if err != nil {
		return nil, nil, err
	}
	v.nodeLog = l
	raw := newRawFS(v, ttl, l)
	raw.fileLog, raw.hdr = l, h
	return raw, func() { _ = l.Close() }, nil
}
