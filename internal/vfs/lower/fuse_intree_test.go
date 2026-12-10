//go:build linux && (amd64 || arm64)

package lower

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/hanwen/go-fuse/v2/fuse"
)

type tracer struct {
	fuse.RawFileSystem
	mu      sync.Mutex
	lines   []string
	armed   atomic.Bool
	hold    chan struct{}
	entered chan struct{}
}

func (r *tracer) note(op string, node uint64, extra string) {
	r.mu.Lock()
	r.lines = append(r.lines, fmt.Sprintf("%s node=%d %s", op, node, extra))
	r.mu.Unlock()
}

func (r *tracer) Lookup(c <-chan struct{}, h *fuse.InHeader, name string, out *fuse.EntryOut) fuse.Status {
	r.note("LOOKUP", h.NodeId, name)
	return r.RawFileSystem.Lookup(c, h, name, out)
}

func (r *tracer) GetAttr(c <-chan struct{}, in *fuse.GetAttrIn, out *fuse.AttrOut) fuse.Status {
	r.note("GETATTR", in.NodeId, "")
	return r.RawFileSystem.GetAttr(c, in, out)
}

func (r *tracer) Open(c <-chan struct{}, in *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	r.note("OPEN", in.NodeId, "")
	return r.RawFileSystem.Open(c, in, out)
}

func (r *tracer) OpenDir(c <-chan struct{}, in *fuse.OpenIn, out *fuse.OpenOut) fuse.Status {
	r.note("OPENDIR", in.NodeId, "")
	return r.RawFileSystem.OpenDir(c, in, out)
}

func (r *tracer) ReadDirPlus(c <-chan struct{}, in *fuse.ReadIn, out *fuse.DirEntryList) fuse.Status {
	r.note("READDIRPLUS", in.NodeId, fmt.Sprint("off=", in.Offset))
	return r.RawFileSystem.ReadDirPlus(c, in, out)
}

func (r *tracer) Read(c <-chan struct{}, in *fuse.ReadIn, buf []byte) (fuse.ReadResult, fuse.Status) {
	r.note("READ", in.NodeId, fmt.Sprint("off=", in.Offset, " size=", in.Size))
	if r.armed.CompareAndSwap(true, false) {
		r.entered <- struct{}{}
		select {
		case <-r.hold:
		case <-c:
		}
	}
	return r.RawFileSystem.Read(c, in, buf)
}

func (r *tracer) dump() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.lines, "\n")
}

func mountLines() string {
	b, _ := os.ReadFile("/proc/self/mountinfo")
	var out []string
	for _, l := range strings.Split(string(b), "\n") {
		if strings.Contains(l, "fuse") || strings.Contains(l, "overlay") {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}

func inodeOf(t *testing.T, path string) uint64 {
	t.Helper()
	fi, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Sys().(*syscall.Stat_t).Ino
}

// TestAKernelHandoffServesWhatWasPendingAndWhatWasOpen hands a mounted connection from one in-tree server and bridge
// to another in the same process, under an overlay mount of each option profile of the product. A read waits in the old
// server while the handoff starts; the old server answers it before the descriptor moves. After the handoff an open
// file and a half-read directory continue, ids that were issued before stay equal, a file that was never looked at
// is served by the new bridge, and the new bridge issues no id that an old one holds. It needs root, /dev/fuse and
// mount(2).
func TestAKernelHandoffServesWhatWasPendingAndWhatWasOpen(t *testing.T) {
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

func fuseConnection(dir string) string {
	var st syscall.Stat_t
	if syscall.Stat(dir, &st) != nil {
		return ""
	}
	return filepath.Join("/sys/fs/fuse/connections", fmt.Sprint(unix.Minor(uint64(st.Dev))))
}

// dumpAndAbort reports the requests that the kernel still holds for the mount and aborts the connection, so that
// every blocked system call of the test returns instead of hanging until the test binary times out.
func dumpAndAbort(t *testing.T, dir, why string, state ...string) {
	conn := fuseConnection(dir)
	waiting, _ := os.ReadFile(filepath.Join(conn, "waiting"))
	t.Errorf("%s: %s waiting=%q\n%s", why, conn, bytes.TrimSpace(waiting), strings.Join(state, "\n"))
	_ = os.WriteFile(filepath.Join(conn, "abort"), []byte("1"), 0o200)
}

func awaitOrAbort[T any](t *testing.T, dir string, ch <-chan T, what string, state func() string) (T, bool) {
	select {
	case v := <-ch:
		return v, true
	case <-time.After(20 * time.Second): //lint:allow wallclock a hung mount has no event to wait for; the dump names what the kernel holds
		dumpAndAbort(t, dir, "timed out waiting for "+what, state())
		var zero T
		return zero, false
	}
}

func handoffUnderOverlay(t *testing.T, overlayOpts string) {
	rt := newRawTree(t)
	tr := &tracer{hold: make(chan struct{}), entered: make(chan struct{}, 8)}
	v, err := New(t.Context(), Config{
		Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), UID: 7, GID: 8,
		InodeSalt: "salt", NodeLog: filepath.Join(t.TempDir(), "nodes.log"),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)

	lower := t.TempDir()
	watchdog := time.AfterFunc(90*time.Second, func() { dumpAndAbort(t, lower, "the test ran too long") }) //lint:allow wallclock a hung mount has no event to wait for
	defer watchdog.Stop()
	m, err := v.mountIntree(t.Context(), lower, MountOpts{}, func(raw fuse.RawFileSystem) fuse.RawFileSystem {
		tr.RawFileSystem = raw
		return tr
	})
	if err != nil {
		skipOrFail(t, fmt.Sprintf("the kernel mount failed: %v", err))
	}
	merged, work, upper := t.TempDir(), t.TempDir(), t.TempDir()
	data := "lowerdir=" + lower + ",upperdir=" + upper + ",workdir=" + work + "," + overlayOpts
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

	before := map[string]uint64{}
	for _, p := range []string{"README", "run.sh", "empty.txt", "sub", "many/f000"} {
		before[p] = inodeOf(t, filepath.Join(merged, p))
	}
	f, err := os.Open(filepath.Join(merged, "README"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	head := make([]byte, 5)
	if _, err := f.Read(head); err != nil {
		t.Fatal(err)
	}
	d, err := os.Open(filepath.Join(merged, "many"))
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	first, err := d.Readdirnames(50)
	if err != nil || len(first) != 50 {
		t.Fatalf("Readdirnames(50) = %d, %v", len(first), err)
	}

	tr.note("ARMED", 0, "")
	tr.armed.Store(true)
	pending := make(chan error, 1)
	go func() {
		b, err := os.ReadFile(filepath.Join(merged, "sub/a.txt"))
		if err == nil && string(b) != "alpha" {
			err = fmt.Errorf("pending read returned %q", b)
		}
		pending <- err
	}()
	state := func() string {
		return "pending read of sub/a.txt: " + fmt.Sprint(readState(pending)) + "\nrequests since the start:\n" + tr.dump() + "\nmounts:\n" + mountLines()
	}
	if _, ok := awaitOrAbort(t, lower, tr.entered, "the read to reach the server", state); !ok {
		close(tr.hold)
		t.FailNow()
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	handed := make(chan error, 1)
	go func() { handed <- m.Handoff(ctx) }()
	select {
	case err := <-handed:
		t.Fatalf("the handoff finished while a request waited in the old server: %v", err)
	case <-time.After(200 * time.Millisecond): //lint:allow wallclock the old server must be seen to wait; no other event marks that moment
	}
	close(tr.hold)
	if err, ok := awaitOrAbort(t, lower, pending, "the pending read", state); !ok || err != nil {
		t.Fatalf("pending read: %v", err)
	}
	if err, ok := awaitOrAbort(t, lower, handed, "the handoff", state); !ok || err != nil {
		t.Fatalf("handoff: %v", err)
	}

	tail, err := io.ReadAll(f)
	if err != nil || string(head)+string(tail) != "hello readme\n" {
		t.Fatalf("the open file continued with %q, %v", tail, err)
	}
	more, err := d.Readdirnames(-1)
	if err != nil || len(first)+len(more) != 300 {
		t.Fatalf("the directory stream gave %d + %d names, %v", len(first), len(more), err)
	}
	seen := map[string]bool{}
	for _, n := range append(first, more...) {
		if seen[n] {
			t.Fatalf("name %s listed twice across the handoff", n)
		}
		seen[n] = true
	}
	fresh, err := os.ReadFile(filepath.Join(merged, "many/f299"))
	if err != nil || string(fresh) != "body 299" {
		t.Fatalf("the file that nothing had looked at read %q, %v", fresh, err)
	}
	deep, err := os.ReadFile(filepath.Join(merged, "sub/deep/b.txt"))
	if err != nil || string(deep) != strings.Repeat("deep ", 100) {
		t.Fatalf("a file of the directory that the pending read opened read %d bytes, %v", len(deep), err)
	}
	held := map[uint64]bool{}
	for p, ino := range before {
		if got := inodeOf(t, filepath.Join(merged, p)); got != ino {
			t.Errorf("%s: inode %d before the handoff and %d after", p, ino, got)
		}
		held[ino] = true
	}
	for _, p := range []string{"sub/a.txt", "sub/deep", "sub/deep/b.txt", "many/f299", "link", "empty"} {
		if _, issued := before[p]; issued {
			continue
		}
		ino := inodeOf(t, filepath.Join(merged, p))
		if held[ino] {
			t.Errorf("%s: the new bridge reused inode %d", p, ino)
		}
		held[ino] = true
	}
}

func readState(c <-chan error) string {
	select {
	case err := <-c:
		return fmt.Sprintf("finished with %v", err)
	default:
		return "still running"
	}
}
