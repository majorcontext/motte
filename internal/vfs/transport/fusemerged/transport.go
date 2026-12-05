//go:build linux

package fusemerged

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/vfs/ctl"
	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/transport/direct"
)

type Transport struct {
	Direct      direct.Transport
	DirectMount bool
	NoWriteback bool
}

var (
	_ transport.Transport = Transport{}
	_ transport.Reclaimer = Transport{}
)

func closeHost(h transport.Host) {
	if h != nil {
		h.Close()
	}
}

type deferServe struct {
	transport.Host
	serve ctl.Workspace
}

func (d *deferServe) Serve(w ctl.Workspace) { d.serve = w }

func (t Transport) Attach(ctx context.Context, w transport.Workspace) (transport.Attachment, error) {
	host := w.Host
	var held *deferServe
	if host != nil {
		held = &deferServe{Host: host}
		w.Host = held
	}
	if err := unmountStale(w.Target); err != nil {
		closeHost(host)
		return nil, err
	}
	inner, err := t.Direct.Attach(ctx, w)
	if err != nil {
		return nil, err
	}
	da := inner.(*direct.Attachment)
	if err := os.MkdirAll(w.Target, 0o755); err != nil {
		return nil, errors.Join(err, da.Detach(ctx))
	}
	raw := newRawFS(da.FS(), clock.Or(w.Clock))
	writeback := !t.NoWriteback && kernelAtLeast(osRelease(), 5, 14)
	srv, err := mount(raw, w.Target, t.DirectMount, writeback)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("mount: %w", err), da.Detach(ctx))
	}
	if host != nil {
		host.Serve(da)
	}
	return &Attachment{Attachment: da, srv: srv, raw: raw, target: w.Target, directMount: t.DirectMount, writeback: writeback}, nil
}

func mount(raw *rawFS, target string, directMount, writeback bool) (*fuse.Server, error) {
	opts := &fuse.MountOptions{
		AllowOther: true, FsName: "motte-merged", Name: "motte-merged",
		MaxWrite: 1 << 20, MaxReadAhead: 1 << 20, MaxBackground: 64, DisableReadDirPlus: true,
		Options: []string{"default_permissions"},
	}
	if writeback {
		opts.ExtraCapabilities |= fuse.CAP_WRITEBACK_CACHE
	}
	if directMount {
		opts.DirectMount = true
		opts.DirectMountStrict = true
		opts.DirectMountFlags = syscall.MS_NOSUID | syscall.MS_NODEV
	}
	srv, err := fuse.NewServer(raw, target, opts)
	if err != nil {
		return nil, err
	}
	go srv.Serve()
	if err := srv.WaitMount(); err != nil {
		_ = srv.Unmount()
		return nil, err
	}
	return srv, nil
}

func (Transport) Release(ctx context.Context, w transport.Workspace) (bool, error) {
	if err := unmountStale(w.Target); err != nil {
		return true, err
	}
	return direct.Transport{}.Release(ctx, w)
}

func (Transport) Remove(ctx context.Context, w transport.Workspace) error {
	return direct.Transport{}.Remove(ctx, w)
}

func mountedAt(target string) (bool, error) {
	b, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false, err
	}
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) > 4 && unescape(f[4]) == filepath.Clean(target) {
			return true, nil
		}
	}
	return false, nil
}

func unescape(s string) string {
	return strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`).Replace(s)
}

func unmountStale(target string) error {
	if target == "" {
		return nil
	}
	for {
		mounted, err := mountedAt(target)
		if err != nil {
			return err
		}
		if !mounted {
			return nil
		}
		if err := syscall.Unmount(target, 0); err != nil {
			return transport.Wrap(transport.ErrUnavailable, "unmount %s: %v", target, err)
		}
	}
}

type Attachment struct {
	*direct.Attachment
	srv    *fuse.Server
	target string

	raw         *rawFS
	directMount bool
	writeback   bool

	mu        sync.Mutex
	unmounted bool
	done      bool
}

var _ transport.Attachment = (*Attachment)(nil)

func (a *Attachment) Path() string { return a.target }

func (a *Attachment) Requests() map[string]uint64 { return a.raw.requests() }

func (a *Attachment) Writeback() bool { return a.writeback }

func (a *Attachment) Barrier(ctx context.Context) error {
	if a.writeback {
		if err := syncMount(a.target); err != nil {
			return err
		}
	}
	return a.Attachment.Barrier(ctx)
}

func (a *Attachment) Dirty(ctx context.Context) ([]ctl.DirtyEntry, ctl.Token, error) {
	if err := a.Barrier(ctx); err != nil {
		var none ctl.Token
		return nil, none, err
	}
	return a.Attachment.Dirty(ctx)
}

func (a *Attachment) Changes(ctx context.Context) ([]ctl.ChangeEntry, ctl.Token, error) {
	if err := a.Barrier(ctx); err != nil {
		var none ctl.Token
		return nil, none, err
	}
	return a.Attachment.Changes(ctx)
}

func (a *Attachment) Token() (ctl.Token, error) {
	if err := a.Barrier(context.Background()); err != nil {
		var none ctl.Token
		return none, err
	}
	return a.Attachment.Token()
}

func syncMount(target string) error {
	f, err := os.Open(target)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return unix.Syncfs(int(f.Fd()))
}

func osRelease() string {
	b, _ := os.ReadFile("/proc/sys/kernel/osrelease")
	return strings.TrimSpace(string(b))
}

func kernelAtLeast(release string, major, minor int) bool {
	var a, b int
	if _, err := fmt.Sscanf(release, "%d.%d", &a, &b); err != nil {
		return false
	}
	return a > major || (a == major && b >= minor)
}

func (a *Attachment) Detach(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.done {
		return nil
	}
	if !a.unmounted {
		if err := a.Barrier(ctx); err != nil {
			return err
		}
		if err := a.srv.Unmount(); err != nil {
			return transport.Wrap(transport.ErrUnavailable, "unmount %s: %v", a.target, err)
		}
		a.unmounted = true
	}
	if err := a.Attachment.Detach(ctx); err != nil {
		srv, merr := mount(a.raw, a.target, a.directMount, a.writeback)
		if merr != nil {
			return errors.Join(err, merr)
		}
		a.srv, a.unmounted = srv, false
		return err
	}
	a.done = true
	return nil
}
