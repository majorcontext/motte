//go:build linux && (amd64 || arm64)

package lower

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/hanwen/go-fuse/v2/fuse"
)

type traced struct {
	op          string
	node, fh    uint64
	off         uint64
	afterSwitch bool
}

type tracer struct {
	fuse.RawFileSystem
	mu      sync.Mutex
	nodes   map[string]uint64
	fhs     map[uint64]uint64
	ops     []traced
	after   bool
	armed   atomic.Bool
	hold    chan struct{}
	entered chan struct{}
}

func (r *tracer) Lookup(c <-chan struct{}, h *fuse.InHeader, name string, out *fuse.EntryOut) fuse.Status {
	st := r.RawFileSystem.Lookup(c, h, name, out)
	r.mu.Lock()
	r.nodes[name] = out.NodeId
	r.mu.Unlock()
	return st
}

func (r *tracer) opened(node, fh uint64) {
	r.mu.Lock()
	r.fhs[node] = fh
	r.mu.Unlock()
}

func (r *tracer) Open(c <-chan struct{}, in *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	st := r.RawFileSystem.Open(c, in, out)
	r.opened(in.NodeId, out.Fh)
	return st
}

func (r *tracer) OpenDir(c <-chan struct{}, in *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	st := r.RawFileSystem.OpenDir(c, in, out)
	r.opened(in.NodeId, out.Fh)
	return st
}

func (r *tracer) record(op string, in *fuse.ReadIn) {
	r.mu.Lock()
	r.ops = append(r.ops, traced{op, in.NodeId, in.Fh, in.Offset, r.after})
	r.mu.Unlock()
}

func (r *tracer) ReadDirPlus(c <-chan struct{}, in *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	r.record("READDIRPLUS", in)
	return r.RawFileSystem.ReadDirPlus(c, in, out)
}

func (r *tracer) ReadDir(c <-chan struct{}, in *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	r.record("READDIR", in)
	return r.RawFileSystem.ReadDir(c, in, out)
}

func (r *tracer) Read(c <-chan struct{}, in *fuse.ReadIn, buf []byte) (fuse.ReadResult, fuse.Status) {
	r.record("READ", in)
	r.mu.Lock()
	held := in.NodeId == r.nodes["a.txt"]
	r.mu.Unlock()
	if held && r.armed.CompareAndSwap(true, false) {
		r.entered <- struct{}{}
		select {
		case <-r.hold:
		case <-c:
		}
	}
	return r.RawFileSystem.Read(c, in, buf)
}

func (r *tracer) afterSwitch() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, o := range r.ops {
		if o.afterSwitch {
			out = append(out, fmt.Sprintf("%s node=%d fh=%d off=%d", o.op, o.node, o.fh, o.off))
		}
	}
	return strings.Join(out, "; ")
}

func (r *tracer) saw(op string, node, fh uint64, offset func(uint64) bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, o := range r.ops {
		if (o.op == op || op == "READDIR" && o.op == "READDIRPLUS") && o.node == node && o.fh == fh && o.afterSwitch && offset(o.off) {
			return true
		}
	}
	return false
}

func mountMinor(t *testing.T, mnt string) uint32 {
	t.Helper()
	parent, err := filepath.EvalSymlinks(filepath.Dir(mnt))
	if err != nil {
		t.Fatal(err)
	}
	real := filepath.Join(parent, filepath.Base(mnt))
	info, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		t.Fatal(err)
	}
	var found string
	for _, line := range strings.Split(string(info), "\n") {
		f := strings.Fields(line)
		if len(f) > 4 && mountinfoPath.Replace(f[4]) == real {
			_, found, _ = strings.Cut(f[2], ":")
		}
	}
	if found == "" {
		t.Fatalf("no mount at %s", real)
	}
	n, err := strconv.ParseUint(found, 10, 32)
	if err != nil {
		t.Fatal(err)
	}
	return uint32(n)
}

// watchdog aborts the connection of the mount at mnt after a minute, from a timer of this process. It starts no
// process: a fork that waits for its child to exec stops the world, the child waits for a server of this process
// when it closes a descriptor of the mount, and the servers wait for the world. The control file is named by the
// device number of the mount root; the descriptor of it is open from now on, so a later connection with the same
// number is never aimed at. A watchdog that fires fails the test. The returned function aborts the connection at once.
func watchdog(t *testing.T, mnt string) (abort func()) {
	t.Helper()
	path := fmt.Sprintf("/sys/fs/fuse/connections/%d/abort", mountMinor(t, mnt))
	fd, err := unix.Open(path, unix.O_WRONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	fired := make(chan struct{})
	timer := time.AfterFunc(time.Minute, func() { //lint:allow wallclock a hung mount has no event to wait for
		defer close(fired)
		_, _ = unix.Write(fd, []byte("1"))
	})
	t.Cleanup(func() {
		if !timer.Stop() {
			<-fired
			t.Error("the watchdog aborted the connection: a call on the mount did not end by itself")
		}
		_ = unix.Close(fd)
	})
	return func() {
		if _, err := unix.Write(fd, []byte("1")); err != nil {
			t.Errorf("abort: %v", err)
		}
	}
}

// TestAKernelHandoffKeepsWhatWasPendingAndWhatWasOpen replaces the server of a mounted connection under an overlay
// mount of each option profile of the product. A read waits in the old server until the old reader is parked; the
// old server answers it, and after the handoff an open file handle reads from the server and a directory handle
// continues at its cookie. It needs root, /dev/fuse and mount(2).
func TestAKernelHandoffKeepsWhatWasPendingAndWhatWasOpen(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		skipOrFail(t, "the test needs root")
	}
	for name, opts := range map[string]string{
		"production": "redirect_dir=on,metacopy=on,index=off,xino=off,nfs_export=off",
		"layer":      "redirect_dir=off,metacopy=off,index=off,xino=off,nfs_export=off",
	} {
		t.Run(name, func(t *testing.T) { handoffUnderOverlay(t, opts) })
	}
}

func handoffUnderOverlay(t *testing.T, overlayOpts string) {
	rt := newRawTree(t)
	tr := &tracer{nodes: map[string]uint64{}, fhs: map[uint64]uint64{}, hold: make(chan struct{}), entered: make(chan struct{}, 8)}
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), UID: 7, GID: 8})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	lower, merged := t.TempDir(), t.TempDir()
	mountCtx, cancelMount := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancelMount()
	m, err := v.mountIntree(mountCtx, lower, MountOpts{}, func(raw fuse.RawFileSystem) fuse.RawFileSystem {
		tr.RawFileSystem = raw
		return tr
	})
	if err != nil {
		skipOrFail(t, fmt.Sprintf("the kernel mount failed: %v", err))
	}
	abort := watchdog(t, lower)
	if b, err := readRaw(lower + "/README"); err != nil || string(b) != "hello readme\n" {
		t.Fatalf("a file that the process opens on its own mount read %q, %v", b, err)
	}
	var overlay atomic.Bool
	t.Cleanup(func() {
		if overlay.Load() {
			if err := syscall.Unmount(merged, 0); err != nil {
				t.Errorf("unmount overlay: %v", err)
			}
		}
		if err := m.Unmount(); err != nil {
			t.Errorf("unmount: %v", err)
		}
	})
	data := "lowerdir=" + lower + ",upperdir=" + t.TempDir() + ",workdir=" + t.TempDir() + "," + overlayOpts
	if err := syscall.Mount("overlay", merged, "overlay", 0, data); err != nil {
		skipOrFail(t, fmt.Sprintf("the overlay mount failed: %v", err))
	}
	overlay.Store(true)
	release := sync.OnceFunc(func() { close(tr.hold) })
	t.Cleanup(release)
	wait := func(what string, ch <-chan error) error {
		select {
		case err := <-ch:
			return err
		case <-time.After(30 * time.Second): //lint:allow wallclock a hung mount has no event to wait for
			abort()
			t.Fatalf("timed out waiting for %s", what)
			return nil
		}
	}

	f, err := openRaw(merged + "/README")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	head := make([]byte, 5)
	if _, err := io.ReadFull(f, head); err != nil {
		t.Fatal(err)
	}
	d, err := openRaw(merged + "/many")
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	first, err := d.Readdirnames(50)
	if err != nil || len(first) != 50 {
		t.Fatalf("Readdirnames(50) = %d, %v", len(first), err)
	}

	tr.armed.Store(true)
	pending := make(chan error, 1)
	go func() {
		b, err := readRaw(merged + "/sub/a.txt")
		if err == nil && string(b) != "alpha" {
			err = fmt.Errorf("pending read returned %q", b)
		}
		pending <- err
	}()
	select {
	case <-tr.entered:
	case <-time.After(30 * time.Second): //lint:allow wallclock a hung mount has no event to wait for
		abort()
		t.Fatal("timed out waiting for the read to reach the server")
	}
	tr.mu.Lock()
	readme, many := tr.nodes["README"], tr.nodes["many"]
	rfh, dfh := tr.fhs[readme], tr.fhs[many]
	tr.mu.Unlock()
	if readme == 0 || many == 0 || rfh == 0 || dfh == 0 {
		t.Fatalf("handles before the switch: README node %d fh %d, many node %d fh %d", readme, rfh, many, dfh)
	}

	old := m.srv
	parked := make(chan error, 1)
	go func() { parked <- old.WaitParked(t.Context()) }()
	handed := make(chan error, 1)
	go func() { handed <- m.Handoff(t.Context()) }()
	if err := wait("the old reader to park", parked); err != nil {
		t.Fatal(err)
	}
	release()
	if err := wait("the pending read", pending); err != nil {
		t.Fatalf("pending read: %v", err)
	}
	if err := wait("the handoff", handed); err != nil {
		t.Fatalf("handoff: %v", err)
	}
	tr.mu.Lock()
	tr.after = true
	tr.mu.Unlock()

	if _, err := unix.FcntlInt(f.Fd(), unix.F_SETFL, unix.O_DIRECT); err != nil {
		t.Fatal(err)
	}
	page, err := unix.Mmap(-1, 0, 4096, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_ANON|unix.MAP_PRIVATE)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Munmap(page)
	n, err := unix.Pread(int(f.Fd()), page[:8], 5)
	if err != nil || string(head)+string(page[:n]) != "hello readme\n" {
		t.Fatalf("the open file read %q after %q, %v", page[:n], head, err)
	}
	more, err := d.Readdirnames(-1)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, name := range append(first, more...) {
		seen[name] = true
	}
	for i := range 300 {
		if name := fmt.Sprintf("f%03d", i); !seen[name] {
			t.Fatalf("the directory stream lost %s", name)
		}
	}
	if len(first)+len(more) != 300 || len(seen) != 300 {
		t.Fatalf("the directory stream gave %d + %d names, %d distinct", len(first), len(more), len(seen))
	}
	if !tr.saw("READ", readme, rfh, func(off uint64) bool { return off == 5 }) {
		t.Errorf("the open file did not read at offset 5 from the server on its handle %d", rfh)
	}
	if !tr.saw("READDIR", many, dfh, func(off uint64) bool { return off > 0 }) {
		t.Errorf("the directory did not continue on its handle %d at a cookie", dfh)
	}
	t.Logf("the READ of sub/a.txt parked and was answered by the old server; after the handoff the server saw: %s", tr.afterSwitch())
}

type counting struct {
	fuse.RawFileSystem
	unmounts atomic.Int32
}

func (c *counting) OnUnmount() {
	c.unmounts.Add(1)
	c.RawFileSystem.OnUnmount()
}

// TestAKernelFailedHandoffReleasesTheBridgeOnce refuses the replacement server after the drain, with a file open. The
// last close of the device aborts the connection, so a later call and the close of the file fail at once, the bridge is
// released once, and the mount unmounts.
func TestAKernelFailedHandoffReleasesTheBridgeOnce(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		skipOrFail(t, "the test needs root")
	}
	rt := newRawTree(t)
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), UID: 7, GID: 8})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	var c counting
	mountCtx, cancelMount := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancelMount()
	m, err := v.mountIntree(mountCtx, t.TempDir(), MountOpts{}, func(raw fuse.RawFileSystem) fuse.RawFileSystem {
		c.RawFileSystem = raw
		return &c
	})
	if err != nil {
		skipOrFail(t, fmt.Sprintf("the kernel mount failed: %v", err))
	}
	f, err := openRaw(m.mnt + "/README")
	if err != nil {
		_ = m.Unmount()
		t.Fatal(err)
	}
	defer f.Close()
	watchdog(t, m.mnt)
	waited := make(chan error, 1)
	go func() { waited <- m.Wait() }()
	for m.attached.Load() < 1 {
		runtime.Gosched()
	}
	m.mopt.MaxWrite /= 2
	if err := m.Handoff(t.Context()); err == nil {
		t.Fatal("a replacement with another maximum write size was accepted")
	}
	if n := c.unmounts.Load(); n != 1 {
		t.Fatalf("the failed handoff released the bridge %d times, want 1", n)
	}
	if err := <-waited; err == nil {
		t.Fatal("Wait returned nil after a handoff that failed")
	}
	if _, err := readRaw(m.mnt + "/run.sh"); !errors.Is(err, syscall.ENOTCONN) {
		t.Fatalf("a call on a mount without a server returned %v, want ENOTCONN", err)
	}
	closed := make(chan struct{})
	go func() { f.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(30 * time.Second): //lint:allow wallclock a hung mount has no event to wait for
		t.Fatal("close of an open file hung after a failed handoff")
	}
	if err := m.Unmount(); err != nil {
		t.Fatalf("unmount after a failed handoff: %v", err)
	}
	if n := c.unmounts.Load(); n != 1 {
		t.Fatalf("the bridge was released %d times after the unmount, want 1", n)
	}
}

type held struct {
	fuse.RawFileSystem
	entered chan struct{}
	release chan struct{}
}

func (h *held) Read(c <-chan struct{}, in *fuse.ReadIn, buf []byte) (fuse.ReadResult, fuse.Status) {
	h.entered <- struct{}{}
	<-h.release
	return h.RawFileSystem.Read(c, in, buf)
}

// TestAKernelAbortWithAReplyInFlightIsADisconnect aborts the connection while a handler holds a request, then lets the
// handler reply. The reply fails because the connection ended, which is no fault of the server.
func TestAKernelAbortWithAReplyInFlightIsADisconnect(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		skipOrFail(t, "the test needs root")
	}
	rt := newRawTree(t)
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), UID: 7, GID: 8})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	h := &held{entered: make(chan struct{}, 1), release: make(chan struct{})}
	m, err := v.mountIntree(t.Context(), t.TempDir(), MountOpts{}, func(raw fuse.RawFileSystem) fuse.RawFileSystem {
		h.RawFileSystem = raw
		return h
	})
	if err != nil {
		skipOrFail(t, fmt.Sprintf("the kernel mount failed: %v", err))
	}
	abort := watchdog(t, m.mnt)
	reading := make(chan struct{})
	go func() { _, _ = readRaw(m.mnt + "/README"); close(reading) }()
	<-h.entered
	abort()
	close(h.release)
	<-reading
	if err := m.Unmount(); err != nil {
		t.Fatalf("a connection aborted with a reply in flight ended with %v", err)
	}
}

// TestAKernelTheMountDoesNotPoll opens and reads a file of the mount through the os package, which registers the
// descriptor with the Go poller. Without DisablePoll the kernel sends FUSE_POLL while it holds the epoll instance that
// the reader of the server waits in, and the process stops.
func TestAKernelTheMountDoesNotPoll(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		skipOrFail(t, "the test needs root")
	}
	rt := newRawTree(t)
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), UID: 7, GID: 8})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	m, err := v.mountIntree(t.Context(), t.TempDir(), MountOpts{}, nil)
	if err != nil {
		skipOrFail(t, fmt.Sprintf("the kernel mount failed: %v", err))
	}
	watchdog(t, m.mnt)
	b, err := os.ReadFile(m.mnt + "/README")
	if err != nil || string(b) != "hello readme\n" {
		t.Fatalf("a read through the os package gave %q, %v", b, err)
	}
	if err := m.Unmount(); err != nil {
		t.Fatalf("unmount: %v", err)
	}
}

func TestAKernelWaitEndsOnlyWithTheMount(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		skipOrFail(t, "the test needs root")
	}
	rt := newRawTree(t)
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), UID: 7, GID: 8})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	m, err := v.mountIntree(t.Context(), t.TempDir(), MountOpts{}, nil)
	if err != nil {
		skipOrFail(t, fmt.Sprintf("the kernel mount failed: %v", err))
	}
	t.Cleanup(func() { _ = m.Unmount() })
	watchdog(t, m.mnt)
	returned := make(chan error, 1)
	go func() { returned <- m.Wait() }()
	attach := func(n int32) {
		for m.attached.Load() < n {
			select {
			case err := <-returned:
				t.Fatalf("Wait returned before attaching to run %d: %v", n, err)
			default:
				runtime.Gosched()
			}
		}
	}
	attach(1)
	if err := m.Handoff(t.Context()); err != nil {
		t.Fatal(err)
	}
	attach(2)
	if err := m.Handoff(t.Context()); err != nil {
		t.Fatal(err)
	}
	attach(3)
	if err := m.Unmount(); err != nil {
		t.Fatalf("unmount: %v", err)
	}
	if err := <-returned; err != nil {
		t.Fatalf("Wait: %v", err)
	}
}

func newWaitedMount(t *testing.T) (m *Intree, abort func(), returned chan error) {
	t.Helper()
	return newWaitedMountOver(t, t.TempDir())
}

func newWaitedMountOver(t *testing.T, dir string) (m *Intree, abort func(), returned chan error) {
	t.Helper()
	if os.Geteuid() != 0 {
		skipOrFail(t, "the test needs root")
	}
	rt := newRawTree(t)
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), UID: 7, GID: 8})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	m, err = v.mountIntree(t.Context(), dir, MountOpts{}, nil)
	if err != nil {
		skipOrFail(t, fmt.Sprintf("the kernel mount failed: %v", err))
	}
	t.Cleanup(func() { _ = m.Unmount() })
	abort = watchdog(t, m.mnt)
	returned = make(chan error, 1)
	go func() { returned <- m.Wait() }()
	for m.attached.Load() < 1 {
		runtime.Gosched()
	}
	return m, abort, returned
}

func TestAKernelWaitReportsAConnectionThatEndedWithTheMountStill(t *testing.T) {
	t.Parallel()
	m, abort, returned := newWaitedMount(t)
	abort()
	if err := <-returned; !errors.Is(err, fuse.ErrDisconnected) {
		t.Fatalf("Wait after an abort returned %v, want an error that wraps ErrDisconnected", err)
	}
	if err := m.Unmount(); err != nil {
		t.Fatalf("unmount of the dead mount: %v", err)
	}
}

func TestAKernelWaitReturnsNilWhenSomeoneElseUnmounts(t *testing.T) {
	t.Parallel()
	m, _, returned := newWaitedMount(t)
	if err := syscall.Unmount(m.mnt, 0); err != nil {
		t.Fatal(err)
	}
	if err := <-returned; err != nil {
		t.Fatalf("Wait after an unmount by another process returned %v, want nil", err)
	}
}

func TestAKernelWaitLeavesAMountThatAnExternalUnmountExposed(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		skipOrFail(t, "the test needs root")
	}
	dir := t.TempDir()
	if err := syscall.Mount("tmpfs", dir, "tmpfs", 0, ""); err != nil {
		skipOrFail(t, fmt.Sprintf("the tmpfs mount failed: %v", err))
	}
	t.Cleanup(func() { _ = syscall.Unmount(dir, 0) })
	if err := os.WriteFile(filepath.Join(dir, "marker"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	m, _, returned := newWaitedMountOver(t, dir)
	if err := syscall.Unmount(m.mnt, 0); err != nil {
		t.Fatal(err)
	}
	if err := <-returned; err != nil {
		t.Fatalf("Wait after an unmount of our mount over another mount returned %v, want nil", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "marker")); err != nil {
		t.Fatalf("the mount underneath did not survive: %v", err)
	}
}
