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
	"go.majorcontext.com/motte/internal/vfs/eintr"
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

// UnmountWait is the time that an unmount gives the kernel to end the connection. It ends with the last mount of the file
// system, and the process that served the mount before a takeover has one in its own namespace until it ends.
const UnmountWait = 10 * time.Second

// UnmountDrain is the time after UnmountWait in which the servers that are left have to end.
const UnmountDrain = 5 * time.Second

// ErrServerRuns means that the mount is gone and that its FUSE server did not end in time. The VFS stays open for it.
var ErrServerRuns = errors.New("vfs: the mount is gone and its FUSE server still runs")

// MountFUSE mounts v at mnt through the host kernel FUSE. A server that comes with an error needs its unmount.
func (v *VFS) MountFUSE(ctx context.Context, mnt string, o MountOpts) (*Server, error) {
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
	return resolveWith(os.Lstat, p)
}

func resolveWith(lstat func(string) (os.FileInfo, error), p string) string {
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
			fi, err := lstat(next)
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

// Server is a go-fuse server whose Unmount and Wait return only when Serve returned. The ones of go-fuse return when the
// request loops ended, and Serve releases the open handles after that.
type Server struct {
	*fuse.Server
	served chan struct{}
	// detach takes the mount away, lazily when it is busy, and does nothing when it is gone.
	detach func() error
}

func (s *Server) Unmount() error {
	if err := s.Server.Unmount(); err != nil {
		return err
	}
	s.Wait()
	return nil
}

func (s *Server) Wait() { <-s.served }

// UnmountUnused is Unmount for a caller that no use of the file system by another process may hold: it detaches a mount
// that stays busy, and waits for the server until the UnmountDrain after by. ErrServerRuns means that the mount is gone
// and that the server serves on until its last user is gone. After a removal that worked, a retry never unmounts by the
// path again. The caller makes one call at a time.
func (s *Server) UnmountUnused(by time.Time) error {
	if err := s.detach(); err != nil {
		return err
	}
	s.detach = func() error { return nil }
	t := time.NewTimer(time.Until(by.Add(UnmountDrain)))
	defer t.Stop()
	select {
	case <-s.served:
		return nil
	case <-t.C:
	}
	select {
	case <-s.served:
		return nil
	default:
		return ErrServerRuns
	}
}

// WaitEnd returns when the server ended, after an unmount that failed.
func (s *Server) WaitEnd() { <-s.served }

// detach takes a mount away with try, and with lazy when it stays. A path that is no mount any more is success, and a lazy
// unmount after it could take a new mount at the path away.
func detach(try, lazy func() error) error {
	gone := func(err error) bool {
		return err == nil || errors.Is(err, syscall.EINVAL) || errors.Is(err, syscall.ENOENT)
	}
	err := try()
	if gone(err) || gone(lazy()) {
		return nil
	}
	return err
}

func detachMount(mnt string) error {
	unmount := func(flags int) func() error {
		return func() error { return eintr.Do(func() error { return syscall.Unmount(mnt, flags) }) }
	}
	if err := detach(unmount(0), unmount(syscall.MNT_DETACH)); err != nil {
		return fmt.Errorf("unmount %s: %w", mnt, err)
	}
	return nil
}

// Serve mounts raw at mnt and serves it. A server that comes with an error needs its unmount.
func Serve(raw fuse.RawFileSystem, mnt string, o *fuse.MountOptions) (*Server, error) {
	srv, err := fuse.NewServer(raw, mnt, o)
	if err != nil {
		return nil, err
	}
	s := &Server{srv, make(chan struct{}), func() error { return detachMount(mnt) }}
	go func() { defer close(s.served); srv.Serve() }()
	return s, srv.WaitMount()
}

func (v *VFS) mountFUSE(mnt string, o MountOpts) (*Server, error) {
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
		return Serve(fs.NewNodeFS(v.Root(), opts), mnt, &opts.MountOptions)
	}
	raw, closeLog, err := v.newRaw(ttl)
	if err != nil {
		return nil, err
	}
	srv, err := Serve(raw, mnt, &opts.MountOptions)
	if srv == nil {
		closeLog()
	}
	return srv, err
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
	b := newRawFS(v, ttl, l)
	b.logf = l
	return b, func() { _ = l.Close() }, nil
}

// mountPoint names the mount point as mountinfo lists it. It resolves the parent only: a lookup of the mount point
// itself is a request to the server of a mount that this process serves, and the server may not run yet.
func mountPoint(mnt string) string {
	return mountPointWith(os.Lstat, mnt)
}

func mountPointWith(lstat func(string) (os.FileInfo, error), mnt string) string {
	abs, err := filepath.Abs(mnt)
	if err != nil {
		return filepath.Clean(mnt)
	}
	return filepath.Join(resolveWith(lstat, filepath.Dir(abs)), filepath.Base(abs))
}

var ErrMountPathForm = errors.New("vfs: the mount point has a dot-dot component or a trailing slash")

var ErrMountSymlink = errors.New("vfs: the mount point is a symbolic link")

// mountRef names a mount by what mountinfo says of it. The mount ID alone is not an identity: the kernel gives the ID
// of an unmounted mount to the next mount, which another server of this process can make at once.
type mountRef struct {
	id, dev, point string
}

func requireMountID(lookup func(string) (mountRef, bool), mnt string) (mountRef, error) {
	r, ok := lookup(mnt)
	if !ok {
		return mountRef{}, fmt.Errorf("vfs: no mount is listed at %s after the mount", mnt)
	}
	return r, nil
}

func mountRefIn(info, point string) (mountRef, bool) {
	var r mountRef
	for _, line := range strings.Split(info, "\n") {
		if f := strings.Fields(line); len(f) > 4 && mountinfoPath.Replace(f[4]) == point {
			r = mountRef{id: f[0], dev: f[2], point: point}
		}
	}
	return r, r.id != ""
}

func (r mountRef) listedIn(info string) bool {
	for _, line := range strings.Split(info, "\n") {
		if f := strings.Fields(line); len(f) > 4 && f[0] == r.id && f[2] == r.dev && mountinfoPath.Replace(f[4]) == r.point {
			return true
		}
	}
	return false
}

func mountIDAt(mnt string) (mountRef, bool) {
	info, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return mountRef{}, false
	}
	return mountRefIn(string(info), mountPoint(mnt))
}

func mountListed(r mountRef) bool {
	info, err := os.ReadFile("/proc/self/mountinfo")
	return err == nil && r.listedIn(string(info))
}

var mountinfoPath = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)
