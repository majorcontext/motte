package stage

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net"
	"os"
	"regexp"
	"slices"
	"syscall"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/eintr"
)

const (
	maxEntries    = 256
	maxCandidates = 64
)

var stageName = regexp.MustCompile(`^\.[ch]\.[0-9a-f]{16}$`)

// Target is a directory whose staging sockets of one kind a sweep may remove.
type Target struct {
	// Dir is the parent of the socket path as written, with its last slash.
	Dir  string
	Kind Kind
	// Mask holds the permission bits that the directory may not have. A directory that has one is not swept.
	Mask fs.FileMode
	// Live is the base name of the socket that a process serves in the directory. It is never a candidate.
	Live string
}

// Options tell a sweep which owners it accepts and where it reports.
type Options struct {
	Uids       []int
	Info, Warn func(format string, args ...any)
	// Mask holds the permission bits that the directory of a stage may not have. New checks it with fstat on the
	// descriptor of the directory that it then stages in.
	Mask fs.FileMode
}

// Result counts what a sweep did.
type Result struct {
	Removed, Vanished, Kept, Skipped, Scanned int
}

// Sweep removes the staging sockets that no process listens at. It opens each directory once, with search permission
// only, and does every operation relative to that descriptor; it lists the directory through a second descriptor and
// skips a directory that it cannot read. It takes the exclusive guard lock of the directory without waiting, and skips a directory
// whose lock a stager holds. A stager holds the shared lock from its bind until its listen returns, so under the
// exclusive lock no cooperating stager has a name that is bound and does not listen, and a refused connect means that
// the name is dead. A name is removed only if it matches a staging name of a kind of the directory exactly, is not the
// live socket, is a socket of one of the uids, is refused a connect of its own socket type, and has the same device,
// inode, type and owner after the connect as before it. The guard lock file is permanent and a sweep never removes it. A principal that can write the directory can still
// swap an entry between that check and the unlink, or interfere with the lock file; the policy of the directory
// trusts such principals. The connect can leave a
// live stage with one queued connection that ends at once, and a live handoff stage logs one failed hello.
func Sweep(targets []Target, o Options) Result {
	type group struct {
		dfd     int
		mask    fs.FileMode
		kinds   []Kind
		live    []string
		display string
	}
	var res Result
	groups := map[[2]uint64]*group{}
	var order [][2]uint64
	for _, t := range targets {
		dir := t.Dir
		if dir == "" {
			dir = "./"
		}
		dfd, err := openDir(dir)
		if err != nil {
			o.Warn("stage: no sweep of %s: %v", dir, err)
			res.Skipped++
			continue
		}
		var st unix.Stat_t
		if err := unix.Fstat(dfd, &st); err != nil {
			o.Warn("stage: no sweep of %s: %v", dir, err)
			_ = unix.Close(dfd)
			res.Skipped++
			continue
		}
		key := [2]uint64{uint64(st.Dev), st.Ino}
		g, ok := groups[key]
		if !ok {
			g = &group{dfd: dfd, display: dir}
			groups[key] = g
			order = append(order, key)
		} else {
			_ = unix.Close(dfd)
		}
		g.mask |= t.Mask
		if !slices.Contains(g.kinds, t.Kind) {
			g.kinds = append(g.kinds, t.Kind)
		}
		if t.Live != "" {
			g.live = append(g.live, t.Live)
		}
	}
	for _, key := range order {
		g := groups[key]
		sweepDir(g.dfd, g.display, g.mask, g.kinds, g.live, o, &res)
		_ = unix.Close(g.dfd)
	}
	return res
}

type buffered struct{ lines []func(Options) }

func (b *buffered) info(format string, args ...any) {
	b.lines = append(b.lines, func(o Options) { o.Info(format, args...) })
}

func (b *buffered) warn(format string, args ...any) {
	b.lines = append(b.lines, func(o Options) { o.Warn(format, args...) })
}

func (b *buffered) flush(o Options) {
	for _, l := range b.lines {
		l(o)
	}
}

func sweepDir(dfd int, display string, mask fs.FileMode, kinds []Kind, live []string, o Options, res *Result) {
	var st unix.Stat_t
	if err := unix.Fstat(dfd, &st); err != nil {
		o.Warn("stage: no sweep of %s: %v", display, err)
		res.Skipped++
		return
	}
	if bits := fs.FileMode(st.Mode) & mask; bits != 0 {
		o.Warn("stage: no sweep of %s, whose mode has the bits %o that its policy refuses", display, bits)
		res.Skipped++
		return
	}
	listing, err := unix.Openat(dfd, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		o.Info("stage: no sweep of %s, which this process cannot read: %v", display, err)
		res.Skipped++
		return
	}
	dir := os.NewFile(uintptr(listing), display)
	defer dir.Close()
	lock, err := openLock(dfd, display)
	if err != nil {
		o.Warn("stage: no sweep of %s: %v", display, err)
		res.Skipped++
		return
	}
	defer unix.Close(lock)
	err = eintr.Do(func() error { return unix.Flock(lock, unix.LOCK_EX|unix.LOCK_NB) })
	switch err {
	case nil:
	case unix.EWOULDBLOCK:
		o.Info("stage: no sweep of %s, which a stager holds", display)
		res.Skipped++
		return
	default:
		o.Warn("stage: no sweep of %s, which cannot be locked: %v", display, err)
		res.Skipped++
		return
	}
	var buf buffered
	sweepLocked(dfd, dir, display, kinds, live, &buf, o.Uids, res)
	_ = unix.Flock(lock, unix.LOCK_UN)
	buf.flush(o)
}

func sweepLocked(dfd int, dir *os.File, display string, kinds []Kind, live []string, buf *buffered, uids []int, res *Result) {
	entries, err := dir.ReadDir(maxEntries)
	if err != nil && !errors.Is(err, io.EOF) {
		buf.warn("stage: the sweep of %s could not read all of the directory: %v", display, err)
	}
	res.Scanned += len(entries)
	if len(entries) == maxEntries {
		buf.warn("stage: the sweep of %s read %d entries and stopped", display, maxEntries)
	}
	probed := 0
	for _, e := range entries {
		kind, ok := kindOf(e.Name(), kinds)
		if !ok || slices.Contains(live, e.Name()) {
			continue
		}
		if probed == maxCandidates {
			buf.warn("stage: the sweep of %s probed %d names and stopped", display, maxCandidates)
			return
		}
		probed++
		sweepName(dfd, display, e.Name(), kind, buf, uids, res)
	}
}

func kindOf(name string, kinds []Kind) (Kind, bool) {
	if !stageName.MatchString(name) {
		return Kind{}, false
	}
	for _, k := range kinds {
		if name[:len(k.Prefix)] == k.Prefix {
			return k, true
		}
	}
	return Kind{}, false
}

func sameEntry(a, b *unix.Stat_t) bool {
	return a.Dev == b.Dev && a.Ino == b.Ino && a.Mode&unix.S_IFMT == b.Mode&unix.S_IFMT && a.Uid == b.Uid
}

func sweepName(dfd int, display, name string, kind Kind, o *buffered, uids []int, res *Result) {
	where := display + name
	var before unix.Stat_t
	if err := unix.Fstatat(dfd, name, &before, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if err != unix.ENOENT {
			o.warn("stage: kept %s: %v", where, err)
			res.Kept++
		}
		return
	}
	if before.Mode&unix.S_IFMT != unix.S_IFSOCK || !slices.Contains(uids, int(before.Uid)) {
		o.info("stage: kept %s, which is not a socket of this user", where)
		res.Kept++
		return
	}
	c, err := (&net.Dialer{}).DialContext(context.Background(), kind.Network, procPath(dfd, name))
	if err == nil {
		_ = c.Close()
	}
	if !errors.Is(err, syscall.ECONNREFUSED) {
		o.info("stage: kept %s, which has a listener or an answer that is not a refusal: %v", where, err)
		res.Kept++
		return
	}
	var after unix.Stat_t
	if err := unix.Fstatat(dfd, name, &after, unix.AT_SYMLINK_NOFOLLOW); err != nil || !sameEntry(&before, &after) {
		o.warn("stage: kept %s, which changed during the sweep", where)
		res.Kept++
		return
	}
	switch err := unix.Unlinkat(dfd, name, 0); err {
	case nil:
		res.Removed++
	case unix.ENOENT:
		res.Vanished++
	default:
		o.warn("stage: could not remove %s: %v", where, err)
		res.Kept++
	}
}
