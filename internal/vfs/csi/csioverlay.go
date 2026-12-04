//go:build linux

package csi

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/ctl"
	"github.com/majorcontext/motte/internal/vfs/lower"
	"github.com/majorcontext/motte/internal/vfs/store"
	telemetry "github.com/majorcontext/motte/internal/vfs/tel"
	volattr "github.com/majorcontext/motte/volume"
)

const (
	overlayOptions      = "redirect_dir=on,metacopy=on,index=off,xino=off,nfs_export=off"
	overlayLayerOptions = "redirect_dir=off,metacopy=off,index=off,xino=off,nfs_export=off"
	legacyOverlayDir    = "overlay"
)

// overlayPaths are the directories of one overlay volume under the state directory.
type overlayPaths struct{ vol, lower, upper, work, base, layers string }

// layerDir is the mount point of the FUSE lower of the i-th layer.
func (o overlayPaths) layerDir(i int) string { return filepath.Join(o.vol, "layer"+strconv.Itoa(i)) }

func isLayerName(name string) bool {
	n, ok := strings.CutPrefix(name, "layer")
	_, err := strconv.Atoi(n)
	return ok && err == nil
}

func (p *NodePlugin) overlayPaths(id string) (overlayPaths, error) {
	if id == "." || id == ".." || strings.ContainsAny(id, ",:\\/") || strings.ContainsAny(p.StateDir, ",:\\") {
		return overlayPaths{}, status.Error(codes.InvalidArgument, "the volume id or the state directory holds a character that overlayfs options cannot carry")
	}
	vol := p.volDir(id)
	return overlayPaths{vol: vol, lower: filepath.Join(vol, "lower"), upper: filepath.Join(vol, "upper"), work: filepath.Join(vol, "work"), base: filepath.Join(vol, "base"), layers: filepath.Join(vol, "layers")}, nil
}

// options lists the base before the layers: overlayfs puts the left lowerdir on top, so a file of the commit is never
// shadowed by a layer. With layers, redirects and metacopy are off: the dirty set resolves a redirect only against the
// base tree, so a renamed directory of a layer would show in the merged view and miss the snapshot. A rename of a
// merged directory then fails with EXDEV, and the caller copies it.
func (o overlayPaths) options(layers int) string {
	lowers, opts := o.lower, overlayOptions
	for i := range layers {
		lowers += ":" + o.layerDir(i)
		opts = overlayLayerOptions
	}
	return "lowerdir=" + lowers + ",upperdir=" + o.upper + ",workdir=" + o.work + "," + opts
}

func (p *NodePlugin) mountOps() mounter {
	if p.mnt != nil {
		return p.mnt
	}
	return osMounter{}
}

// isOverlayVolume reports whether an overlay publish wrote the base file of the volume. The file exists before any
// mount of the volume does.
func (p *NodePlugin) isOverlayVolume(id string) bool {
	o, err := p.overlayPaths(id)
	if err != nil {
		return false
	}
	_, err = os.Lstat(o.base)
	return err == nil
}

// layer is the lower layer of an overlay volume with the control socket that its VFS serves.
type layer struct {
	lower   lowerLayer
	l       net.Listener
	stop    func()
	mounted bool
	extra   []*layerMount
	cache   *store.Cache
	// stopPacks ends the packs that read the merged view.
	stopPacks func()
}

func (y *layer) endPacks() {
	if y.stopPacks != nil {
		y.stopPacks()
		y.stopPacks = nil
	}
}

// release unmounts the FUSE lower, stops the control socket and closes the VFS. It never touches the overlay.
// A lower that does not unmount is detached, which is safe only because the caller has unmounted the overlay.
func (y *layer) release(m mounter, dir string) error {
	y.endPacks()
	var first error
	for _, lm := range slices.Backward(y.extra) {
		if err := lm.release(m); err != nil && first == nil {
			first = err
		}
	}
	y.extra = nil
	if first != nil {
		return first
	}
	if y.mounted {
		if err := y.lower.unmount(); err != nil {
			if derr := m.unmount(dir, syscall.MNT_DETACH); derr != nil {
				return err
			}
		}
		y.mounted = false
	}
	if y.stop != nil {
		y.stop()
	} else if y.l != nil {
		_ = y.l.Close()
	}
	y.lower.close()
	if y.cache != nil {
		_ = y.cache.Close()
	}
	return nil
}

// umount unmounts target without MNT_DETACH. A path that is no mount point is already gone; EBUSY is retryable.
func umount(m mounter, target string) error {
	err := m.unmount(target, 0)
	switch {
	case err == nil, errors.Is(err, syscall.EINVAL), errors.Is(err, syscall.ENOENT):
		return nil
	case errors.Is(err, syscall.EBUSY):
		return status.Errorf(codes.Unavailable, "unmount %s: %v", target, err)
	}
	return status.Errorf(codes.Internal, "unmount %s: %v", target, err)
}

// publishOverlay mounts the workspace as a kernel overlay over a read-only FUSE lower layer. It holds no plugin lock.
func (p *NodePlugin) publishOverlay(ctx context.Context, req *csi.NodePublishVolumeRequest, pub volattr.Publication, tel telemetry.Telemetry) (vol *volume, err error) {
	base, err := gitpack.ParseSHA(pub.Commit)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	o, err := p.overlayPaths(req.VolumeId)
	if err != nil {
		return nil, err
	}
	ctlDir, err := p.ctlDir(req.VolumeContext, pub.Workspace)
	if err != nil {
		return nil, err
	}
	if err = p.claimCtlDir(ctlDir, req.VolumeId); err != nil {
		return nil, err
	}
	m := p.mountOps()
	ents, err := m.mounts()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read mountinfo: %v", err)
	}
	edits, err := dirHasEntries(o.upper)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	defer func() {
		if err != nil {
			err = p.failPublish(ctx, m, o, edits, tel, err)
		}
	}()
	if err = os.MkdirAll(o.vol, 0o700); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	if err = m.probe(o.upper); err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "the node plugin needs CAP_SYS_ADMIN and trusted.* attributes on %s: %v", p.StateDir, err)
	}
	if err = releaseStale(m, ents, o, req.TargetPath); err != nil {
		return nil, err
	}
	if err = p.prepareVolume(ctx, o, pub.Commit, ctlDir, tel); err != nil {
		return nil, err
	}
	return p.mountVolume(ctx, req, pub, tel, o, base, ctlDir)
}

// failPublish keeps the volume when upper held edits before the attempt, or when a mount of the volume is left,
// and answers Unavailable so that the kubelet tracks the volume and unpublishes it later. Otherwise nothing durable
// exists: it removes the volume and returns err. It never removes the control directory of the pod, because the
// control socket volume may be bound to it.
func (p *NodePlugin) failPublish(ctx context.Context, m mounter, o overlayPaths, edits bool, tel telemetry.Telemetry, err error) error {
	if !edits {
		if ents, merr := m.mounts(); merr == nil && len(referencing(ents, o)) == 0 {
			if rerr := removeVolume(ctx, o, tel); rerr == nil {
				return err
			}
		}
	}
	if status.Code(err) == codes.Unavailable {
		return err
	}
	return status.Errorf(codes.Unavailable, "%v", err)
}

// removeVolume deletes the entries of the volume directory one by one and the lower mount point with os.Remove,
// because a RemoveAll through a dead FUSE lower never succeeds. A lower that stays is logged, not an error.
func removeVolume(ctx context.Context, o overlayPaths, tel telemetry.Telemetry) error {
	names, err := os.ReadDir(o.vol)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return status.Error(codes.Internal, err.Error())
	}
	for _, n := range names {
		if path := filepath.Join(o.vol, n.Name()); path != o.lower && !isLayerName(n.Name()) {
			if err := os.RemoveAll(path); err != nil {
				return status.Error(codes.Internal, err.Error())
			}
		}
	}
	for _, n := range names {
		if isLayerName(n.Name()) {
			if err := os.Remove(filepath.Join(o.vol, n.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
				tel.LogError(ctx, "a layer mount point stays", err)
			}
		}
	}
	if err := os.Remove(o.lower); err != nil && !errors.Is(err, os.ErrNotExist) {
		tel.LogError(ctx, "the lower mount point stays", err)
	}
	if err := os.Remove(o.vol); err != nil && !errors.Is(err, os.ErrNotExist) {
		tel.LogError(ctx, "the volume directory stays", err)
	}
	return nil
}

// referencing lists the mounts that hold the upper directory or the lower mount point of a volume.
func referencing(ents []mountEntry, o overlayPaths) []mountEntry {
	var out []mountEntry
	for _, e := range ents {
		if e.FSType == "overlay" && e.upperdir() == o.upper || e.Mountpoint == o.lower || isLayerMount(o, e) {
			out = append(out, e)
		}
	}
	return out
}

// releaseStale makes room for a fresh mount. The plugin serves a ready volume itself, so an overlay of this volume
// at the target belongs to a plugin that died: its FUSE lower is dead. That overlay goes first. Then no overlay may
// reference upper, because a pod that still runs keeps the superblock in its own mount namespace and the plugin never
// mounts under it. Only then the stale FUSE lower goes.
func releaseStale(m mounter, ents []mountEntry, o overlayPaths, target string) error {
	var atTarget, atLower bool
	var layerMounts []string
	for _, e := range ents {
		switch {
		case isLayerMount(o, e):
			layerMounts = append(layerMounts, e.Mountpoint)
		case e.Mountpoint == target && (e.FSType == "overlay" && e.upperdir() == o.upper || e.FSType == "fuse.motte-vfs"):
			atTarget = true
		case e.Mountpoint == o.lower:
			atLower = true
		}
	}
	if atTarget {
		if err := umount(m, target); err != nil {
			return err
		}
		var err error
		if ents, err = m.mounts(); err != nil {
			return status.Errorf(codes.Internal, "read mountinfo: %v", err)
		}
	}
	if err := noOverlayRefs(ents, o); err != nil {
		return err
	}
	for _, dir := range layerMounts {
		if err := unmountLower(m, dir); err != nil {
			return err
		}
	}
	if atLower {
		return unmountLower(m, o.lower)
	}
	return nil
}

func isLayerMount(o overlayPaths, e mountEntry) bool {
	return filepath.Dir(e.Mountpoint) == o.vol && isLayerName(filepath.Base(e.Mountpoint))
}

// noOverlayRefs fails with Unavailable while an overlay of upper is mounted anywhere.
func noOverlayRefs(ents []mountEntry, o overlayPaths) error {
	for _, e := range ents {
		if e.FSType == "overlay" && e.upperdir() == o.upper {
			return status.Errorf(codes.Unavailable, "an overlay at %s (pid %d, mount namespace %s) still references %s", e.Mountpoint, e.PID, e.NS, o.upper)
		}
	}
	return nil
}

// unmountLower unmounts a FUSE lower that this process does not serve. A dead FUSE unmounts plainly; the lazy
// unmount is the last resort, and the caller has shown that no overlay references the lower.
func unmountLower(m mounter, dir string) error {
	err := umount(m, dir)
	if status.Code(err) == codes.OK {
		return nil
	}
	if derr := m.unmount(dir, syscall.MNT_DETACH); derr != nil && !errors.Is(derr, syscall.EINVAL) && !errors.Is(derr, syscall.ENOENT) {
		return err
	}
	return nil
}

// prepareVolume decides what survives of an earlier upper directory, then writes the base file. A non-empty upper
// directory whose base file is missing or names another commit is discarded: the control plane holds everything
// that the workspace reported. The base file is durable before any mount.
func (p *NodePlugin) prepareVolume(ctx context.Context, o overlayPaths, commit, ctlDir string, tel telemetry.Telemetry) error {
	fail := func(err error) error { return status.Error(codes.Internal, err.Error()) }
	rel, err := filepath.Rel(filepath.Join(p.StateDir, "ctl"), ctlDir)
	if err != nil {
		return fail(err)
	}
	if err := os.WriteFile(filepath.Join(o.vol, ctlDirFile), []byte(rel), 0o600); err != nil {
		return fail(err)
	}
	if _, err := os.Lstat(filepath.Join(o.vol, legacyOverlayDir)); err == nil {
		tel.Log().WarnContext(ctx, "discarding the overlay directory of a legacy mount", tel.Corr.LogAttrs()...)
		if err := os.RemoveAll(filepath.Join(o.vol, legacyOverlayDir)); err != nil {
			return fail(err)
		}
	}
	have, err := os.ReadFile(o.base)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fail(err)
	}
	used, err := dirHasEntries(o.upper)
	if err != nil {
		return fail(err)
	}
	if used && strings.TrimSpace(string(have)) != commit {
		tel.Log().WarnContext(ctx, "discarding the upper directory: the base file names another commit or is missing", tel.Corr.LogAttrs()...)
		if err := os.Remove(filepath.Join(o.vol, ctl.UnsyncedFile)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fail(err)
		}
		if err := os.RemoveAll(o.upper); err != nil {
			return fail(err)
		}
	}
	if err := os.RemoveAll(o.work); err != nil {
		return fail(err)
	}
	if err := os.MkdirAll(o.upper, 0o755); err != nil {
		return fail(err)
	}
	if err := os.Chown(o.upper, int(p.UID), int(p.GID)); err != nil {
		return fail(err)
	}
	if err := os.Chmod(o.upper, 0o755); err != nil {
		return fail(err)
	}
	if err := os.Mkdir(o.work, 0o700); err != nil {
		return fail(err)
	}
	if err := writeBase(o, commit); err != nil {
		return fail(err)
	}
	return nil
}

func dirHasEntries(dir string) (bool, error) {
	f, err := os.Open(dir)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	_, err = f.Readdirnames(1)
	if errors.Is(err, io.EOF) {
		return false, nil
	}
	return err == nil, err
}

// writeBase replaces the base file atomically and makes it durable: write and sync a new file, rename it, sync the
// directory.
func writeBase(o overlayPaths, commit string) error { return writeDurable(o.vol, o.base, commit) }

// writeDurable replaces the file with data: write a temporary file, sync it, rename it, sync the directory.
func writeDurable(dir, file, data string) error {
	tmp := file + ".new"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.WriteString(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, file); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// mountVolume opens the commit, mounts the FUSE lower and then the overlay at the target. A failure undoes the
// steps in reverse order and keeps the volume directory.
func (p *NodePlugin) mountVolume(ctx context.Context, req *csi.NodePublishVolumeRequest, pub volattr.Publication, tel telemetry.Telemetry, o overlayPaths, base gitpack.SHA, ctlDir string) (*volume, error) {
	m := p.mountOps()
	epoch := ctl.NewEpoch(pub.Epoch)
	st := &store.HTTPStore{BaseURL: p.APIURL, Client: p.HTTP, Tel: tel, Grant: func(context.Context) (string, error) {
		now := pub
		now.Epoch = epoch.Load()
		return p.Grant(now)
	}}
	cacheDir := filepath.Join(p.StateDir, "cache")
	cache := store.NewCache(st, cacheDir)
	cache.Trees = store.SharedTrees
	if err := cache.UseSegments(); err != nil {
		return nil, status.Errorf(codes.Internal, "node cache: %v", err)
	}
	ll, err := m.openLower(ctx, lower.Config{
		Store: st, CacheDir: cacheDir, UpperDir: o.upper, Base: base,
		UID: p.UID, GID: p.GID, Cache: cache, Clock: p.Clock, Telemetry: tel,
	}, epoch)
	if err != nil {
		_ = cache.Close()
	}
	if errors.Is(err, store.ErrGrantRefused) {
		return nil, status.Errorf(codes.PermissionDenied, "open %s: %v", pub.Repo, err)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "open %s: %v", pub.Repo, err)
	}
	y := &layer{lower: ll, cache: cache}
	undo := func(err error) (*volume, error) {
		if rerr := y.release(m, o.lower); rerr != nil {
			tel.LogError(ctx, "undo of a failed publish", rerr)
		}
		return nil, err
	}
	if err := os.Mkdir(o.lower, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return undo(status.Error(codes.Internal, err.Error()))
	}
	if err := os.MkdirAll(req.TargetPath, 0o755); err != nil {
		return undo(status.Error(codes.Internal, err.Error()))
	}
	if y.l, err = ctl.Listen(filepath.Join(ctlDir, volattr.CtlSocket), int(p.UID), int(p.GID)); err != nil {
		return undo(status.Errorf(codes.Internal, "control socket: %v", err))
	}
	if err := ll.mount(ctx, o.lower); err != nil {
		return undo(status.Errorf(codes.Internal, "mount: %v", err))
	}
	y.mounted = true
	y.stop = ll.serve(y.l, func(err error) { tel.LogError(ctx, "control socket failed", err) })
	edits, err := dirHasEntries(o.upper)
	if err != nil {
		return undo(status.Error(codes.Internal, err.Error()))
	}
	env := layerEnv{cfg: lower.Config{Store: st, CacheDir: cacheDir, Cache: cache, UID: p.UID, GID: p.GID, Clock: p.Clock, Telemetry: tel}, epoch: epoch, base: ll, pub: pub, o: o, edits: edits, tel: tel}
	y.extra, err = p.mountLayers(ctx, m, env)
	if err != nil {
		return undo(err)
	}
	if err := m.mountOverlay(req.TargetPath, o.options(len(y.extra))); err != nil {
		return undo(status.Errorf(codes.Internal, "mount overlay: %v", err))
	}
	p.startPacks(env, req.TargetPath, y)
	return &volume{ready: true, lay: y, tel: tel}, nil
}

// unpublishOverlay unmounts the overlay, checks that no mount namespace still references upper, then unmounts the
// FUSE lower, and only then deletes the volume directory. While a reference remains it fails and leaves the lower
// running. It is the one place that deletes upper and work.
func (p *NodePlugin) unpublishOverlay(ctx context.Context, req *csi.NodeUnpublishVolumeRequest, vol *volume, tel telemetry.Telemetry) (*csi.NodeUnpublishVolumeResponse, error) {
	o, err := p.overlayPaths(req.VolumeId)
	if err != nil {
		return nil, err
	}
	m := p.mountOps()
	if vol != nil {
		vol.lay.endPacks()
	}
	if err := umount(m, req.TargetPath); err != nil {
		return nil, err
	}
	ents, err := m.mounts()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "read mountinfo: %v", err)
	}
	if err := noOverlayRefs(ents, o); err != nil {
		return nil, err
	}
	if vol != nil {
		if err := vol.lay.release(m, o.lower); err != nil {
			return nil, status.Errorf(codes.Internal, "unmount %s: %v", o.lower, err)
		}
	} else {
		for _, e := range slices.Backward(ents) {
			if isLayerMount(o, e) {
				if err := unmountLower(m, e.Mountpoint); err != nil {
					return nil, err
				}
			}
		}
		if err := unmountLower(m, o.lower); err != nil {
			return nil, err
		}
	}
	if err := p.removeCtlDir(o.vol); err != nil {
		return nil, err
	}
	if err := removeVolume(ctx, o, tel); err != nil {
		return nil, err
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}
