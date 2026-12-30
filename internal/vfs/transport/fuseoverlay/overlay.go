//go:build linux

package fuseoverlay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/transport"
	"go.majorcontext.com/motte/internal/vfs/volumetree"
)

const (
	overlayOptions      = "redirect_dir=on,metacopy=on,index=off,xino=off,nfs_export=off"
	overlayLayerOptions = "redirect_dir=off,metacopy=off,index=off,xino=off,nfs_export=off"
	legacyOverlayDir    = "overlay"
)

type overlayPaths struct{ vol, lower, upper, work, base, layers string }

func (o overlayPaths) layerDir(i int) string { return filepath.Join(o.vol, "layer"+strconv.Itoa(i)) }

func isLayerName(name string) bool {
	n, ok := strings.CutPrefix(name, "layer")
	_, err := strconv.Atoi(n)
	return ok && err == nil
}

func pathsOf(dir string) (overlayPaths, error) {
	if strings.ContainsAny(dir, ",:\\") {
		return overlayPaths{}, transport.Wrap(transport.ErrInvalid, "the state directory holds a character that overlayfs options cannot carry")
	}
	return overlayPaths{vol: dir, lower: filepath.Join(dir, "lower"), upper: filepath.Join(dir, "upper"), work: filepath.Join(dir, "work"), base: filepath.Join(dir, "base"), layers: filepath.Join(dir, "layers")}, nil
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

func (t *Transport) mountOps() mounter {
	if t.mnt != nil {
		return t.mnt
	}
	return osMounter{intree: t.Intree}
}

type layer struct {
	lower     lowerLayer
	dir       string
	host      transport.Host
	mounted   bool
	extra     []*layerMount
	tel       tel.Telemetry
	stopPacks func()
}

func (y *layer) lowers() []lowerLayer {
	out := []lowerLayer{y.lower}
	for _, lm := range y.extra {
		out = append(out, lm.ref.sh.lower)
	}
	return out
}

func (y *layer) endPacks() {
	if y.stopPacks != nil {
		y.stopPacks()
		y.stopPacks = nil
	}
}

// release unmounts the layers and the FUSE lower, stops the control socket and closes the VFS and then the node
// cache. It never touches the overlay. A lower that stays busy is detached, which is safe only because the caller has
// unmounted the overlay. A layer or the lower that stays keeps its state, so a retry finishes the job.
func (y *layer) release(m mounter, set *sharedMounts, by time.Time) error {
	y.endPacks()
	var first error
	for _, lm := range slices.Backward(y.extra) {
		if err := lm.release(m, set, y.tel, by); err != nil && first == nil {
			first = err
		}
	}
	if first != nil {
		return first
	}
	var running error
	if y.mounted {
		if running = y.lower.unmount(by); running != nil && !errors.Is(running, lower.ErrServerRuns) {
			return running
		}
		y.mounted = false
	}
	if y.host != nil {
		y.host.Stop()
	}
	set.retained.Close(y.dir, y.tel, running, y.lower.waitEnd, y.close)
	return nil
}

func (y *layer) close() {
	y.lower.close()
	if y.host != nil {
		y.host.Close()
	}
}

// abandon is release for a publish that failed, which has no caller that tries again. A mount that stays belongs to the
// next unpublish of the volume, and its server is retained until then.
func (y *layer) abandon(m mounter, set *sharedMounts, by time.Time) {
	for _, lm := range slices.Backward(y.extra) {
		lm.abandon(m, set, y.tel, by)
	}
	y.extra = nil
	if err := y.release(m, set, by); err != nil {
		set.retained.Close(y.dir, y.tel, err, y.lower.waitEnd, y.close)
	}
}

// umount unmounts target without MNT_DETACH. A path that is no mount point is already gone; EBUSY is retryable.
func umount(m mounter, target string) error {
	err := m.unmount(target, 0)
	switch {
	case err == nil, errors.Is(err, syscall.EINVAL), errors.Is(err, syscall.ENOENT):
		return nil
	case errors.Is(err, syscall.EBUSY):
		return transport.Wrap(transport.ErrUnavailable, "unmount %s: %v", target, err)
	}
	return fmt.Errorf("unmount %s: %w", target, err)
}

// failPublish keeps the volume when upper held edits before the attempt, or when a mount of the volume is left,
// and answers Unavailable so that the host tracks the volume and detaches it later. Otherwise nothing durable
// exists: it removes the volume and returns err.
func failPublish(ctx context.Context, m mounter, o overlayPaths, edits bool, tl tel.Telemetry, err error) error {
	if !edits {
		if ents, merr := m.mounts(); merr == nil && len(referencing(ents, o)) == 0 {
			if rerr := removeVolume(ctx, o, tl); rerr == nil {
				return err
			}
		}
	}
	if errors.Is(err, transport.ErrUnavailable) {
		return err
	}
	return transport.Wrap(transport.ErrUnavailable, "%v", err)
}

// removeVolume deletes the entries of the volume directory one by one and the lower mount point with os.Remove,
// because a RemoveAll through a dead FUSE lower never succeeds. A lower that stays is logged, not an error.
func removeVolume(ctx context.Context, o overlayPaths, tl tel.Telemetry) error {
	names, err := os.ReadDir(o.vol)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, n := range names {
		if path := filepath.Join(o.vol, n.Name()); path != o.lower && !isLayerName(n.Name()) {
			if strings.HasSuffix(n.Name(), ".nodes") {
				removeUnheldLog(path)
				continue
			}
			if err := volumetree.Remove(ctx, path); err != nil {
				return err
			}
		}
	}
	for _, n := range names {
		if isLayerName(n.Name()) {
			if err := os.Remove(filepath.Join(o.vol, n.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
				tl.LogError(ctx, "a layer mount point stays", err)
			}
		}
	}
	if err := os.Remove(o.lower); err != nil && !errors.Is(err, os.ErrNotExist) {
		tl.LogError(ctx, "the lower mount point stays", err)
	}
	if err := os.Remove(o.vol); err != nil && !errors.Is(err, os.ErrNotExist) {
		tl.LogError(ctx, "the volume directory stays", err)
	}
	return nil
}

func referencing(ents []mountEntry, o overlayPaths) []mountEntry {
	var out []mountEntry
	for _, e := range ents {
		if e.FSType == "overlay" && e.upperdir() == o.upper || e.Mountpoint == o.lower || isLayerMount(o, e) {
			out = append(out, e)
		}
	}
	return out
}

// releaseStale makes room for a fresh mount. The host serves a ready volume itself, so an overlay of this volume
// at the target belongs to a host that died: its FUSE lower is dead. That overlay goes first. Then no overlay may
// reference upper, because a pod that still runs keeps the superblock in its own mount namespace and the host never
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
			return fmt.Errorf("read mountinfo: %w", err)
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

// noOverlayRefs answers Unavailable while any mount namespace holds an overlay of upper.
func noOverlayRefs(ents []mountEntry, o overlayPaths) error {
	for _, e := range ents {
		if e.FSType == "overlay" && e.upperdir() == o.upper {
			return transport.Wrap(transport.ErrUnavailable, "an overlay at %s (pid %d, mount namespace %s) still references %s", e.Mountpoint, e.PID, e.NS, o.upper)
		}
	}
	return nil
}

// removeUnheldLog removes a node log that no process holds. A held log belongs to a mount that serves, and an unlink
// would orphan its lock for the next owner of the name; a probe with a non-blocking exclusive lock tells the two apart,
// and the unlink runs while the probe holds the lock and only when the path still names the file that it holds, as
// CreateFileLog checks, because a mount can replace the log between the open and the lock.
func removeUnheldLog(path string) { removeUnheldLogAfterOpen(path, nil) }

func removeUnheldLogAfterOpen(path string, afterOpen func()) {
	f, err := os.OpenFile(path, os.O_RDWR|syscall.O_CLOEXEC, 0)
	if err != nil {
		return
	}
	defer f.Close()
	if afterOpen != nil {
		afterOpen()
	}
	if syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		return
	}
	fi, ferr := f.Stat()
	pi, perr := os.Lstat(path)
	if ferr == nil && perr == nil && os.SameFile(fi, pi) {
		_ = os.Remove(path)
	}
}

// unmountLower unmounts a FUSE lower that this process does not serve. A dead FUSE unmounts plainly; the lazy
// unmount is the last resort, and the caller has shown that no overlay references the lower.
func unmountLower(m mounter, dir string) error {
	if err := umountOrDetach(m, dir); err != nil {
		return err
	}
	removeUnheldLog(dir + ".nodes")
	return nil
}

func umountOrDetach(m mounter, dir string) error {
	err := umount(m, dir)
	if err == nil {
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
func prepareVolume(ctx context.Context, w transport.Workspace, o overlayPaths) error {
	commit := w.Base.String()
	if _, err := os.Lstat(filepath.Join(o.vol, legacyOverlayDir)); err == nil {
		w.Telemetry.Log().WarnContext(ctx, "discarding the overlay directory of a legacy mount", w.Telemetry.Corr.LogAttrs()...)
		if err := volumetree.Remove(ctx, filepath.Join(o.vol, legacyOverlayDir)); err != nil {
			return err
		}
	}
	have, err := os.ReadFile(o.base)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	used, err := dirHasEntries(o.upper)
	if err != nil {
		return err
	}
	if used && strings.TrimSpace(string(have)) != commit {
		w.Telemetry.Log().WarnContext(ctx, "discarding the upper directory: the base file names another commit or is missing", w.Telemetry.Corr.LogAttrs()...)
		if err := volumetree.Remove(ctx, o.upper); err != nil {
			return err
		}
	}
	if err := volumetree.Remove(ctx, o.work); err != nil {
		return err
	}
	if err := os.MkdirAll(o.upper, 0o755); err != nil {
		return err
	}
	if err := os.Chown(o.upper, int(w.UID), int(w.GID)); err != nil {
		return err
	}
	if err := os.Chmod(o.upper, 0o755); err != nil {
		return err
	}
	if err := os.Mkdir(o.work, 0o700); err != nil {
		return err
	}
	return writeBase(o, commit)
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

func writeBase(o overlayPaths, commit string) error { return writeDurable(o.vol, o.base, commit) }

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
