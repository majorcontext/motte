//go:build linux

// Package fuseoverlay is the Linux mount transport: a read-only FUSE lower layer of the base commit under a kernel
// overlay whose upper directory holds the edits. The dirty set is read from the upper directory.
package fuseoverlay

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
)

// Transport mounts workspaces as overlays. The zero value is ready; New names it.
type Transport struct {
	// Bridge selects the FUSE server of the lower layers: lower.BridgeFS, or lower.BridgeRaw. Empty is the node bridge.
	Bridge string
	// Intree serves the lower layers with the in-tree resumable FUSE server on the raw bridge, which a takeover can
	// export. It needs CAP_SYS_ADMIN and linux amd64 or arm64, and it replaces Bridge.
	Intree bool
	// Predecessor names the process that AdoptLowers adopts from, whose mounts the namespace of this process may not
	// show. Nil adopts only mounts that this process shows.
	Predecessor func() (Predecessor, error)

	mnt    mounter
	shared sharedMounts

	mu     sync.Mutex
	vols   map[string]*attachment
	busy   int
	frozen bool
	// adopting is set from the start of AdoptLowers until Start or Abandon.
	adopting bool
}

var (
	_ transport.Transport = (*Transport)(nil)
	_ transport.Reclaimer = (*Transport)(nil)
	_ transport.Validator = (*Transport)(nil)
)

func New() *Transport { return &Transport{} }

// Attach prepares the volume in w.StateDir, mounts the FUSE lower layer of w.Base and the overlay at w.Target. It
// holds no lock. A failure undoes the steps in reverse order and keeps the volume directory when upper held edits
// or a mount of the volume is left; that failure is ErrUnavailable.
func (*Transport) Validate(w transport.Workspace) error {
	_, err := pathsOf(w.StateDir)
	return err
}

func (t *Transport) Attach(ctx context.Context, w transport.Workspace) (_ transport.Attachment, err error) {
	early := func(err error) (transport.Attachment, error) {
		closeHost(w)
		return nil, err
	}
	if err := t.enter(); err != nil {
		return early(err)
	}
	defer t.leave()
	o, err := pathsOf(w.StateDir)
	if err != nil {
		return early(err)
	}
	m := t.mountOps()
	ents, err := m.mounts()
	if err != nil {
		return early(fmt.Errorf("read mountinfo: %w", err))
	}
	edits, err := dirHasEntries(o.upper)
	if err != nil {
		return early(err)
	}
	defer func() {
		if err != nil {
			err = failPublish(ctx, m, o, edits, w.Telemetry, err)
		}
	}()
	if err = os.MkdirAll(o.vol, 0o700); err != nil {
		return early(err)
	}
	if err = m.probe(o.upper); err != nil {
		return early(transport.Wrap(transport.ErrPrecondition, "the node plugin needs CAP_SYS_ADMIN and trusted.* attributes on %s: %v", o.vol, err))
	}
	if err = releaseStale(m, ents, o, w.Target); err != nil {
		return early(err)
	}
	if w.Host != nil {
		if err = w.Host.Prepare(); err != nil {
			return early(err)
		}
	}
	if err = prepareVolume(ctx, w, o); err != nil {
		return early(err)
	}
	if w.Host != nil {
		if err = w.Host.Open(); err != nil {
			return early(err)
		}
	}
	return t.mountVolume(ctx, w, o)
}

func closeHost(w transport.Workspace) {
	if w.Host != nil {
		w.Host.Close()
	}
}

// mountVolume undoes its steps in reverse order on failure and keeps the volume directory.
func (t *Transport) mountVolume(ctx context.Context, w transport.Workspace, o overlayPaths) (*attachment, error) {
	defer store.Busy()()
	m := t.mountOps()
	cfg := t.lowerConfig(w)
	base := cfg
	base.UpperDir, base.Base = o.upper, w.Base
	ll, err := m.openLower(ctx, base)
	if err != nil {
		closeHost(w)
	}
	if errors.Is(err, store.ErrGrantRefused) {
		return nil, transport.Wrap(transport.ErrDenied, "open %s: %v", w.Base, err)
	}
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", w.Base, err)
	}
	y := &layer{lower: ll, dir: o.lower, host: w.Host, tel: w.Telemetry}
	by := cleanupLimit()
	undo := func(err error) (*attachment, error) {
		if w.Host != nil {
			w.Host.Stop()
		}
		y.abandon(m, &t.shared, by())
		return nil, err
	}
	if err := os.Mkdir(o.lower, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return undo(err)
	}
	if err := os.MkdirAll(w.Target, 0o755); err != nil {
		return undo(err)
	}
	if w.Host != nil {
		if err := w.Host.Listen(); err != nil {
			return undo(fmt.Errorf("control socket: %w", err))
		}
	}
	// A mount that failed late can have a server.
	y.mounted = true
	if err := ll.mount(ctx, o.lower); err != nil {
		return undo(fmt.Errorf("mount: %w", err))
	}
	if w.Host != nil {
		w.Host.Serve(ll.workspace())
	}
	edits, err := dirHasEntries(o.upper)
	if err != nil {
		return undo(err)
	}
	env := layerEnv{cfg: cfg, base: ll, env: w.LayerEnv, o: o, edits: edits, tel: w.Telemetry, set: &t.shared, by: by}
	if w.Host != nil {
		env.packs = w.Host.SetLayers
	}
	y.extra, err = mountLayers(ctx, m, env)
	if err != nil {
		return undo(err)
	}
	if err := m.mountOverlay(w.Target, o.options(len(y.extra))); err != nil {
		return undo(fmt.Errorf("mount overlay: %w", err))
	}
	startPacks(env, w.Target, y)
	a := &attachment{Workspace: ll.workspace(), t: t, o: o, target: w.Target, lay: y, lowers: y.lowers()}
	t.register(a)
	return a, nil
}

func (t *Transport) lowerConfig(w transport.Workspace) lower.Config {
	return lower.Config{Store: w.Cache.Store, CacheDir: w.Cache.Dir, Cache: w.Cache, UID: w.UID, GID: w.GID, Clock: w.Clock, Telemetry: w.Telemetry, Bridge: t.Bridge}
}

// Release unmounts what a process that died left for w: the overlay at the target, then the layers from the last,
// then the base lower. It deletes nothing. A volume with no base file was never mounted by this transport.
func (t *Transport) Release(ctx context.Context, w transport.Workspace) (bool, error) {
	if err := t.enter(); err != nil {
		return false, err
	}
	defer t.leave()
	o, err := pathsOf(w.StateDir)
	if err != nil {
		return false, nil
	}
	if _, err := os.Lstat(o.base); err != nil {
		return false, nil
	}
	m := t.mountOps()
	if err := umount(m, w.Target); err != nil {
		return true, err
	}
	ents, err := m.mounts()
	if err != nil {
		return true, fmt.Errorf("read mountinfo: %w", err)
	}
	if err := noOverlayRefs(ents, o); err != nil {
		return true, err
	}
	for _, e := range slices.Backward(ents) {
		if isLayerMount(o, e) {
			if err := unmountLower(m, e.Mountpoint); err != nil {
				return true, err
			}
		}
	}
	if err := unmountLower(m, o.lower); err != nil {
		return true, err
	}
	return true, t.shared.reclaim(m, ents, o)
}

// Remove deletes upper, work and the other files of the volume. It never walks into a lower mount point.
func (t *Transport) Remove(ctx context.Context, w transport.Workspace) error {
	if err := t.enter(); err != nil {
		return err
	}
	defer t.leave()
	o, err := pathsOf(w.StateDir)
	if err != nil {
		return err
	}
	return removeVolume(ctx, o, w.Telemetry)
}

type attachment struct {
	ctl.Workspace
	t      *Transport
	o      overlayPaths
	target string
	// lowers are the lowers that the overlay needs. They do not change after the attach or the adoption.
	lowers []lowerLayer

	mu     sync.Mutex
	lay    *layer
	done   bool
	state  atomic.Int32
	ending atomic.Bool
}

func (a *attachment) Path() string { return a.target }

// Lost reports whether the server of a lower of the workspace ended while its mount was in use.
func (a *attachment) Lost() bool { return slices.ContainsFunc(a.lowers, lowerLayer.lost) }

var _ transport.Served = (*attachment)(nil)

func (a *attachment) Served() ctl.Workspace { return a.Workspace }

// CallStats exists because ctl.Server type-asserts it on its Workspace.
func (a *attachment) CallStats() *tel.CallStats {
	if cs, ok := a.Workspace.(interface{ CallStats() *tel.CallStats }); ok {
		return cs.CallStats()
	}
	return nil
}

func (a *attachment) Barrier(context.Context) error {
	f, err := os.Open(a.target)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	return unix.Syncfs(int(f.Fd()))
}

// Detach unmounts the overlay, checks that no mount namespace still references upper, then releases the FUSE lower.
// While a reference remains it fails with ErrUnavailable and leaves the lower running. It deletes no file.
// It succeeds also when a server runs on after its mount is gone: see lower.Retained.
func (a *attachment) Detach(context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.t.enter(); err != nil {
		return err
	}
	defer a.t.leave()
	if a.state.Load() != attLive {
		return transport.Wrap(transport.ErrUnavailable, "the volume is not served by this process yet or any more")
	}
	if a.done {
		return nil
	}
	m := a.t.mountOps()
	a.lay.endPacks()
	if err := umount(m, a.target); err != nil {
		return err
	}
	a.ending.Store(true)
	ents, err := m.mounts()
	if err != nil {
		return fmt.Errorf("read mountinfo: %w", err)
	}
	if err := noOverlayRefs(ents, a.o); err != nil {
		return err
	}
	if err := a.lay.release(m, &a.t.shared, time.Now().Add(lower.UnmountWait)); err != nil {
		return transport.Wrap(transport.ErrUnavailable, "unmount %s: %v", a.o.lower, err)
	}
	a.done = true
	a.t.unregister(a)
	return nil
}

// Ending reports whether Detach unmounted the overlay, also when it failed later: the volume serves nothing from then on.
func (a *attachment) Ending() bool { return a.ending.Load() }
