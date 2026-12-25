//go:build linux

package fuseoverlay

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"syscall"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/eintr"
)

// Predecessor is the process that a takeover adopts the lowers from.
type Predecessor struct {
	PID int
	// Alive fails when the process ended, so that another process can have its PID.
	Alive func() error
}

const lowerType = "fuse.motte-vfs"

// lowerDirs names every mount that the volumes of set need in the state directory: the lowers, base and shared, and the
// bind of a shared lower in each volume that has it as a layer. The value is the directory whose file system the mount
// has to show.
func lowerDirs(set Lowers, byID map[string]Lower) map[string]string {
	need := map[string]string{}
	for _, l := range set.Lowers {
		need[l.Dir] = l.Dir
	}
	for _, v := range set.Volumes {
		for _, ly := range v.Layers {
			need[ly.Dir] = byID[ly.Lower].Dir
		}
	}
	return need
}

func mountsAt(ents []mountEntry) map[string][]mountEntry {
	at := make(map[string][]mountEntry, len(ents))
	for _, e := range ents {
		at[e.Mountpoint] = append(at[e.Mountpoint], e)
	}
	return at
}

// sameMounts fails unless ents has exactly one mount at each directory of need, which shows the whole file system of the
// lower that want has there. A directory without its mount is empty, and so can be a subdirectory of the file system: a
// bind of either gives a volume an empty layer without an error. A plugin mounts once at each directory, so with two
// mounts it is not known which one a path shows.
func sameMounts(need map[string]string, want, ents []mountEntry, whose string) error {
	have, wanted := mountsAt(ents), mountsAt(want)
	whole := func(es []mountEntry) bool { return len(es) == 1 && es[0].FSType == lowerType && es[0].Root == "/" }
	for dir, src := range need {
		if e, w := have[dir], wanted[src]; !whole(e) || !whole(w) || e[0].Dev != w[0].Dev {
			return fmt.Errorf("%s has no mount of the lower %s at %s", whose, src, dir)
		}
	}
	return nil
}

// bringMounts gives this process the mounts of need that the predecessor has and that its own namespace does not show:
// the state directory of a pod is private to its container. The predecessor is frozen from its export until it rolls back,
// and after that no takeover takes, so a table that changes here is the table of a takeover that fails. undo unmounts what
// was attached: the copies hold the file systems, so an unmount by the predecessor would wait for them.
func (t *Transport) bringMounts(m mounter, need map[string]string) (undo func() error, err error) {
	undo = func() error { return nil }
	if t.Predecessor == nil {
		return undo, nil
	}
	p, err := t.Predecessor()
	if err != nil {
		return undo, err
	}
	theirs, err := m.mountsOf(p.PID)
	if err != nil {
		return undo, fmt.Errorf("read the mounts of the old process: %w", err)
	}
	if err := sameMounts(need, theirs, theirs, "the old process"); err != nil {
		return undo, err
	}
	ours, err := m.ownMounts()
	if err != nil {
		return undo, fmt.Errorf("read mountinfo: %w", err)
	}
	shown, dirs := mountsAt(ours), []string(nil)
	for dir := range need {
		if _, ok := shown[dir]; !ok {
			dirs = append(dirs, dir)
		}
	}
	if len(dirs) > 0 {
		slices.Sort(dirs)
		attached, err := m.copyMounts(p, dirs)
		undo = func() error {
			var first error
			for _, dir := range attached {
				if err := m.unmount(dir, syscall.MNT_DETACH); err != nil && first == nil {
					first = fmt.Errorf("unmount the copy at %s: %w", dir, err)
				}
			}
			return first
		}
		if err != nil {
			return undo, fmt.Errorf("copy the mounts of the old process: %w", err)
		}
		if ours, err = m.ownMounts(); err != nil {
			return undo, fmt.Errorf("read mountinfo: %w", err)
		}
	}
	return undo, sameMounts(need, theirs, ours, "this process")
}

func (osMounter) mountsOf(pid int) ([]mountEntry, error) {
	b, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "mountinfo"))
	if err != nil {
		return nil, err
	}
	return parseMountinfo(string(b))
}

// copyMounts attaches a copy of the mount that p has at each of dirs to the same path here, and returns the paths that
// it attached, also with an error. The kernel copies a mount only for a thread in the namespace of the mount.
func (osMounter) copyMounts(p Predecessor, dirs []string) (attached []string, err error) {
	ns, err := os.Open(filepath.Join("/proc", strconv.Itoa(p.PID), "ns", "mnt"))
	if err != nil {
		return nil, err
	}
	defer ns.Close()
	if err := p.Alive(); err != nil {
		return nil, err
	}
	var trees []int
	defer func() {
		for _, fd := range trees {
			_ = unix.Close(fd)
		}
	}()
	onLostThread(func() {
		if err = unix.Unshare(unix.CLONE_FS); err != nil {
			err = fmt.Errorf("unshare the file system attributes of the thread: %w", err)
			return
		}
		if err = eintr.Do(func() error { return unix.Setns(int(ns.Fd()), unix.CLONE_NEWNS) }); err != nil {
			err = fmt.Errorf("join the mount namespace of process %d: %w", p.PID, err)
			return
		}
		for _, dir := range dirs {
			fd, oerr := eintr.Value(func() (int, error) {
				return unix.OpenTree(unix.AT_FDCWD, dir, unix.OPEN_TREE_CLONE|unix.O_CLOEXEC|unix.AT_NO_AUTOMOUNT|unix.AT_SYMLINK_NOFOLLOW)
			})
			if oerr != nil {
				err = fmt.Errorf("copy the mount %s: %w", dir, oerr)
				return
			}
			trees = append(trees, fd)
		}
	})
	if err != nil {
		return nil, err
	}
	for i, dir := range dirs {
		if err := eintr.Do(func() error {
			return unix.MoveMount(trees[i], "", unix.AT_FDCWD, dir, unix.MOVE_MOUNT_F_EMPTY_PATH)
		}); err != nil {
			return attached, fmt.Errorf("attach the copy at %s: %w", dir, err)
		}
		attached = append(attached, dir)
	}
	return attached, nil
}

// onLostThread runs f on a thread that no other goroutine ever gets: the goroutine ends without an unlock, and the
// runtime then ends its thread. The main thread cannot end, and /proc/self shows its namespace, so f never runs there.
func onLostThread(f func()) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		runtime.LockOSThread()
		if unix.Gettid() == unix.Getpid() {
			onLostThread(f)
			runtime.UnlockOSThread()
			return
		}
		f()
	}()
	<-done
}
