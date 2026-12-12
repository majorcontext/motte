//go:build linux && (amd64 || arm64)

package lower

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/nodeid"
)

func TestAdoptRefusesAStateOfAnotherLogBeforeItServes(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	dir := t.TempDir()
	ob := logVFS(t, rt, filepath.Join(dir, "a.log"))
	logVFS(t, rt, filepath.Join(dir, "b.log"))
	s, err := ob.snapshot(fuse.Profile{})
	if err != nil {
		t.Fatal(err)
	}
	state, err := s.marshal()
	if err != nil {
		t.Fatal(err)
	}
	other, err := os.OpenFile(filepath.Join(dir, "b.log"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if _, err := rt.open(t, "").AdoptIntree(t.Context(), t.TempDir(), MountOpts{}, nil, other, state); !errors.Is(err, ErrHandoffLog) {
		t.Fatalf("AdoptIntree with another node log returned %v, want ErrHandoffLog", err)
	}
}

func TestExportRefusesABridgeWithoutANodeLog(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	m := &Intree{fsys: newRawFS(rt.open(t, ""), time.Hour, nil)}
	if _, err := m.Export(t.Context()); !errors.Is(err, ErrHandoffNoLog) {
		t.Fatalf("Export without a node log returned %v, want ErrHandoffNoLog", err)
	}
}

func handoffOf(t *testing.T, ob *rawFS, logPath string) (*handoffState, *os.File) {
	t.Helper()
	(&side{fs: ob, ids: map[string]uint64{"": 1}}).walk(t, []string{"sub", "sub/deep"})
	s, err := ob.snapshot(fuse.Profile{})
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(logPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return s, f
}

func TestAdoptedLogOutlivesTheFileOfTheCaller(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	p := filepath.Join(t.TempDir(), "a.log")
	s, f := handoffOf(t, logVFS(t, rt, p), p)
	l, _, err := rt.open(t, "").adoptLog(f, s, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	recs := make([]nodeid.Record, 1<<17)
	for i := range recs {
		recs[i] = nodeid.Record{Slot: uint64(i) + 100, Parent: 1}
	}
	if err := l.Append(recs); err != nil {
		t.Fatalf("an append that grows the log after the caller closed its file: %v", err)
	}
	if err := l.Release(); err != nil {
		t.Fatal(err)
	}
}

func TestAdoptRefusesALogOfAnotherTreeOrSalt(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	p := filepath.Join(t.TempDir(), "a.log")
	s, f := handoffOf(t, logVFS(t, rt, p), p)
	tree := rt.open(t, "")
	tree.base[0] ^= 1
	if _, _, err := tree.adoptLog(f, s, nil); !errors.Is(err, ErrHandoffLog) {
		t.Errorf("a log of another base tree: %v, want ErrHandoffLog", err)
	}
	if _, _, err := rt.open(t, "salt").adoptLog(f, s, nil); !errors.Is(err, ErrHandoffLog) {
		t.Errorf("a log of another inode salt: %v, want ErrHandoffLog", err)
	}
	l, _, err := rt.open(t, "").adoptLog(f, s, nil)
	if err != nil {
		t.Fatalf("the log of the same tree and salt: %v", err)
	}
	_ = l.Release()
}

func TestAdoptDoesNotLookAtTheMountPoint(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	p := filepath.Join(t.TempDir(), "a.log")
	s, f := handoffOf(t, logVFS(t, rt, p), p)
	state, err := s.marshal()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	link := filepath.Join(dir, "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	_, err = rt.open(t, "").AdoptIntree(t.Context(), link, MountOpts{}, nil, f, state)
	if err == nil || errors.Is(err, ErrMountSymlink) {
		t.Fatalf("AdoptIntree on a symbolic link returned %v, want the refusal of the mount table", err)
	}
}

func exportedOf(t *testing.T, b *rawFS, gen, current uint64) (*Intree, *Exported) {
	t.Helper()
	m := &Intree{fsys: b, exporting: true, gen: current}
	m.cond = sync.NewCond(&m.mu)
	fd, err := unix.Open("/dev/null", unix.O_RDONLY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	return m, &Exported{m: m, gen: gen, fd: fd}
}

func TestAStaleExportEndsNothing(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	m, stale := exportedOf(t, newRawFS(rt.open(t, ""), time.Hour, nil), 1, 2)
	defer unix.Close(stale.fd)
	if err := stale.Done(); !errors.Is(err, ErrExportEnded) {
		t.Errorf("Done of an export that a later one replaced: %v, want ErrExportEnded", err)
	}
	if err := stale.Rollback(); !errors.Is(err, ErrExportEnded) {
		t.Errorf("Rollback of an export that a later one replaced: %v, want ErrExportEnded", err)
	}
	if !m.exporting || m.handedOff {
		t.Errorf("a stale export changed the state: exporting %v, handed off %v", m.exporting, m.handedOff)
	}
}

func TestUnmountDuringAndAfterAHandoff(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	m, e := exportedOf(t, newRawFS(rt.open(t, ""), time.Hour, nil), 1, 1)
	if err := m.Unmount(); !errors.Is(err, ErrExportInProcess) {
		t.Errorf("Unmount during an export: %v, want ErrExportInProcess", err)
	}
	if err := e.Done(); err != nil {
		t.Fatal(err)
	}
	if err := m.Unmount(); err != nil {
		t.Errorf("Unmount after a handoff: %v, want nil and no unmount", err)
	}
}

func TestTheOldVFSCloseKeepsTheRecordsOfTheNewOwner(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	p := filepath.Join(t.TempDir(), "a.log")
	ob := logVFS(t, rt, p)
	s, f := handoffOf(t, ob, p)
	nv := rt.open(t, "")
	l, tbl, err := nv.adoptLog(f, s, nil)
	if err != nil {
		t.Fatal(err)
	}
	nb := newRawFS(nv, time.Hour, nil)
	if err := nb.restore(t.Context(), s, tbl, l); err != nil {
		t.Fatal(err)
	}
	before := tbl.Len()
	(&side{fs: nb, ids: map[string]uint64{"": 1}}).walk(t, []string{"empty"})
	_, e := exportedOf(t, ob, 1, 1)
	if err := e.Done(); err != nil {
		t.Fatal(err)
	}
	ob.v.Close()
	data, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if _, rep, err := nodeid.Replay(data); err != nil || rep.Len() != before+1 {
		t.Fatalf("the log has %d directories after the old VFS closed (err %v), want %d", rep.Len(), err, before+1)
	}
}

func TestAKnownDirectoryNeedsNoStore(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	p := filepath.Join(t.TempDir(), "a.log")
	old := &side{name: "old", fs: logVFS(t, rt, p), ids: map[string]uint64{"": 1}}
	old.walk(t, []string{"sub", "sub/deep", "sub/deep/b.txt"})
	s, err := old.fs.(*rawFS).snapshot(fuse.Profile{})
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	nv := rt.open(t, "")
	l, tbl, err := nv.adoptLog(f, s, nil)
	if err != nil {
		t.Fatal(err)
	}
	nb := newRawFS(nv, time.Hour, nil)
	if err := nb.restore(t.Context(), s, tbl, l); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"sub/deep", "sub/deep/b.txt"} {
		if errno := nb.known(old.ids[name]); errno != 0 {
			t.Errorf("known(%s) = %v, want 0", name, errno)
		}
	}
	n := 0
	nb.dirs.Range(func(_, _ any) bool { n++; return true })
	if n > 1 {
		t.Errorf("known rebuilt %d directories, which reads the store", n-1)
	}
}

func TestAFlushOfAMovedHandleReadsNoStore(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	p := filepath.Join(t.TempDir(), "a.log")
	old := &side{fs: logVFS(t, rt, p), ids: map[string]uint64{"": 1}}
	old.walk(t, []string{"sub", "sub/a.txt"})
	var of fuse.OpenOut
	old.fs.Open(nil, &fuse.OpenIn{InHeader: hdr(old.ids["sub/a.txt"])}, &of)
	s, err := old.fs.(*rawFS).snapshot(fuse.Profile{})
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(p, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	nv := rt.open(t, "")
	l, tbl, err := nv.adoptLog(f, s, nil)
	if err != nil {
		t.Fatal(err)
	}
	nb := newRawFS(nv, time.Hour, nil)
	if err := nb.restore(t.Context(), s, tbl, l); err != nil {
		t.Fatal(err)
	}
	in := &fuse.FlushIn{InHeader: hdr(old.ids["sub/a.txt"]), Fh: of.Fh}
	if st := nb.Flush(nil, in); st != fuse.Status(syscall.ENOSYS) {
		t.Errorf("Flush of a moved handle = %v, want ENOSYS", st)
	}
	if nb.files[of.Fh].h != nil {
		t.Error("Flush opened the blob of a moved handle")
	}
	in.Fh = 0
	if st := nb.Flush(nil, in); st != fuse.OK {
		t.Errorf("Flush with no handle of a known file = %v, want OK", st)
	}
}

func TestDoneReleasesTheFileHandlesOfTheOldBridge(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	old := &side{fs: logVFS(t, rt, filepath.Join(t.TempDir(), "a.log")), ids: map[string]uint64{"": 1}}
	old.walk(t, []string{"sub", "sub/a.txt"})
	var of fuse.OpenOut
	old.fs.Open(nil, &fuse.OpenIn{InHeader: hdr(old.ids["sub/a.txt"])}, &of)
	b := old.fs.(*rawFS)
	f := b.files[of.Fh]
	if f == nil || f.h == nil {
		t.Fatal("the open file holds no blob")
	}
	_, e := exportedOf(t, b, 1, 1)
	if err := e.Done(); err != nil {
		t.Fatal(err)
	}
	if f.h != nil || len(b.files) != 0 {
		t.Errorf("after Done the handle is released = %v and %d files stay", f.h == nil, len(b.files))
	}
}
