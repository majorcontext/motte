//go:build linux && (amd64 || arm64)

package lower

import (
	"fmt"
	"io"
	"os"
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

func (r *tracer) saw(op string, node, fh uint64, pastStart bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, o := range r.ops {
		if (o.op == op || op == "READDIR" && o.op == "READDIRPLUS") && o.node == node && o.fh == fh && o.afterSwitch && (!pastStart || o.off > 0) {
			return true
		}
	}
	return false
}

func abortPath(t *testing.T, mnt string) string {
	b, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range strings.Split(string(b), "\n") {
		if f := strings.Fields(l); len(f) > 4 && f[4] == mnt {
			_, minor, _ := strings.Cut(f[2], ":")
			return "/sys/fs/fuse/connections/" + minor + "/abort"
		}
	}
	t.Fatalf("no mount of %s in mountinfo", mnt)
	return ""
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
	m, err := v.mountIntree(t.Context(), lower, MountOpts{}, func(raw fuse.RawFileSystem) fuse.RawFileSystem {
		tr.RawFileSystem = raw
		return tr
	})
	if err != nil {
		skipOrFail(t, fmt.Sprintf("the kernel mount failed: %v", err))
	}
	conn := abortPath(t, lower)
	abort := func() {
		if err := os.WriteFile(conn, []byte("1"), 0o200); err != nil {
			t.Errorf("abort: %v", err)
		}
	}
	watchdog := time.AfterFunc(90*time.Second, abort) //lint:allow wallclock a hung mount has no event to wait for
	t.Cleanup(func() { watchdog.Stop() })
	data := "lowerdir=" + lower + ",upperdir=" + t.TempDir() + ",workdir=" + t.TempDir() + "," + overlayOpts
	if err := syscall.Mount("overlay", merged, "overlay", 0, data); err != nil {
		_ = m.Unmount()
		skipOrFail(t, fmt.Sprintf("the overlay mount failed: %v", err))
	}
	t.Cleanup(func() {
		if err := syscall.Unmount(merged, 0); err != nil {
			t.Errorf("unmount overlay: %v", err)
		}
		if err := m.Unmount(); err != nil {
			t.Errorf("unmount: %v", err)
		}
	})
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

	f, err := os.Open(merged + "/README")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	head := make([]byte, 5)
	if _, err := io.ReadFull(f, head); err != nil {
		t.Fatal(err)
	}
	d, err := os.Open(merged + "/many")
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
		b, err := os.ReadFile(merged + "/sub/a.txt")
		if err == nil && string(b) != "alpha" {
			err = fmt.Errorf("pending read returned %q", b)
		}
		pending <- err
	}()
	entered := make(chan error, 1)
	go func() { <-tr.entered; entered <- nil }()
	wait("the read to reach the server", entered)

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
	n, err := unix.Pread(int(f.Fd()), page[:8], 5)
	if err != nil || string(head)+string(page[:n]) != "hello readme\n" {
		t.Fatalf("the open file read %q after %q, %v", page[:n], head, err)
	}
	more, err := d.Readdirnames(-1)
	if err != nil || len(first)+len(more) != 300 {
		t.Fatalf("the directory stream gave %d + %d names, %v", len(first), len(more), err)
	}
	tr.mu.Lock()
	readme, many := tr.nodes["README"], tr.nodes["many"]
	rfh, dfh := tr.fhs[readme], tr.fhs[many]
	tr.mu.Unlock()
	if !tr.saw("READ", readme, rfh, false) {
		t.Errorf("the open file did not read from the server on its own handle %d", rfh)
	}
	if !tr.saw("READDIR", many, dfh, true) {
		t.Errorf("the directory did not continue on its own handle %d at a cookie", dfh)
	}
	t.Logf("the READ of sub/a.txt parked and was answered by the old server; after the handoff the server saw: %s", tr.afterSwitch())
}
