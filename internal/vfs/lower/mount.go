//go:build linux

package lower

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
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

// ErrTempOnMount reports a temporary directory on the mount that the daemon serves. The check runs once, at mount
// time, and compares paths: it does not see a bind alias of the mount or a later change of TMPDIR.
var ErrTempOnMount = errors.New("vfs: the temporary directory is on the mount that the daemon serves: point TMPDIR elsewhere")

func refuseTempOnMount(mnt string) error {
	tmp, mntReal := resolvePath(os.TempDir()), resolvePath(mnt)
	if rel, err := filepath.Rel(mntReal, tmp); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("%w: %s is on %s", ErrTempOnMount, tmp, mntReal)
	}
	return nil
}

// resolvePath resolves p component by component, as a lookup does: a dot-dot follows the directory that a link led
// to, and a link whose target does not exist still leads to it. A component that cannot be looked up, or the fortieth link, ends the walk.
func resolvePath(p string) string {
	if !filepath.IsAbs(p) {
		wd, err := os.Getwd()
		if err != nil {
			return filepath.Clean(p)
		}
		p = wd + "/" + p
	}
	cur, rest := "/", strings.Split(p, "/")
	for links := 0; len(rest) > 0; rest = rest[1:] {
		switch c := rest[0]; c {
		case "", ".":
		case "..":
			cur = filepath.Dir(cur)
		default:
			next := filepath.Join(cur, c)
			fi, err := os.Lstat(next)
			if err != nil {
				return filepath.Join(append([]string{cur}, rest...)...)
			}
			if fi.Mode()&os.ModeSymlink == 0 {
				cur = next
				continue
			}
			target, err := os.Readlink(next)
			if err != nil || links == 40 {
				return filepath.Join(append([]string{cur}, rest...)...)
			}
			links++
			if filepath.IsAbs(target) {
				cur = "/"
			}
			rest = append(strings.Split(target, "/"), rest[1:]...)
			rest = append([]string{""}, rest...)
		}
	}
	return cur
}

func (v *VFS) mountFUSE(mnt string, o MountOpts) (*fuse.Server, error) {
	target, err := filepath.Abs(mnt)
	if err == nil {
		err = refuseTempOnMount(target)
	}
	if err != nil {
		return nil, err
	}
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
	l, err := nodeid.CreateFileLog(v.cfg.NodeLog, h)
	if err != nil {
		return nil, nil, err
	}
	v.nodeLog = l
	return newRawFS(v, ttl, l), func() { _ = l.Close() }, nil
}
