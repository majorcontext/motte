package nfs_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"syscall"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/merged"
	"go.majorcontext.com/motte/internal/vfs/transport"
	"go.majorcontext.com/motte/internal/vfs/transport/nfs"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
	"go.majorcontext.com/motte/internal/vfs/upperstore"
)

type faultDisk struct {
	upperstore.Disk
	// A failAt of zero fails no flush.
	failAt, syncs atomic.Int32
}

func (d *faultDisk) Point(name string) error {
	if name == upperstore.PointBeforeSegmentFsync {
		if n, at := d.syncs.Add(1), d.failAt.Load(); at > 0 && n >= at {
			return fmt.Errorf("injected flush failure")
		}
	}
	return d.Disk.Point(name)
}

type conformant struct {
	*nfs.Transport
	disk *faultDisk
}

func (c conformant) FailDetach(t *testing.T, a transport.Attachment) func() {
	c.disk.failAt.Store(c.disk.syncs.Load() + 2)
	t.Cleanup(func() {
		if out, err := exec.Command("/sbin/umount", a.Path()).CombinedOutput(); err != nil {
			t.Errorf("umount of the attachment that a failed Detach left served: %v: %s", err, out)
		}
	})
	return nil
}

// TestTransportConformance mounts through mount(8) as the user of the test. MOTTE_TEST_REQUIRE_NFS=1 makes a host
// that cannot mount fail the test instead of skipping it.
func TestTransportConformance(t *testing.T) {
	t.Parallel()
	const env = "MOTTE_TEST_REQUIRE_NFS"
	if runtime.GOOS != "darwin" {
		transporttest.SkipOrFail(t, env, "the test needs macOS")
	}
	probe := transporttest.NewWorkspace(t, map[string]string{"a": "A"})
	att, err := nfs.New(nfs.Options{}).Attach(t.Context(), probe)
	if err != nil {
		transporttest.SkipOrFail(t, env, "the host cannot mount: "+err.Error())
	}
	if err := att.Detach(context.Background()); err != nil {
		t.Fatal(err)
	}
	transporttest.Run(t, func(*testing.T) transport.Transport {
		d := &faultDisk{Disk: upperstore.OSDisk{}}
		return conformant{nfs.New(nfs.Options{Merged: merged.Options{Disk: d}}), d}
	})
}

// waitingLock waits for the upper store lock instead of failing. A process that forks holds a copy of every open
// descriptor until its child runs exec, and flock outlives the close of the descriptor that took it.
type waitingLock struct{ upperstore.Disk }

func (waitingLock) Lock(path string) (io.Closer, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

func attachOrSkip(t *testing.T, w transport.Workspace) transport.Attachment {
	t.Helper()
	if runtime.GOOS != "darwin" {
		transporttest.SkipOrFail(t, "MOTTE_TEST_REQUIRE_NFS", "the test needs macOS")
	}
	a, err := nfs.New(nfs.Options{Merged: merged.Options{Disk: waitingLock{upperstore.OSDisk{}}}}).Attach(t.Context(), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Detach(context.Background()) })
	return a
}

// A mount that this workspace did not make holds the target: the stored port of a workspace that never served is
// zero and names no mount.
func TestMountOfAnotherWorkspaceIsRefused(t *testing.T) {
	t.Parallel()
	first := transporttest.NewWorkspace(t, map[string]string{"a": "A"})
	attachOrSkip(t, first)
	second := transporttest.NewWorkspace(t, map[string]string{"a": "A"})
	second.Target = first.Target
	if _, err := nfs.New(nfs.Options{}).Attach(t.Context(), second); !errors.Is(err, transport.ErrUnavailable) {
		t.Fatalf("Attach over the mount of another workspace answers %v, want ErrUnavailable", err)
	}
}

// A state directory that another base commit made starts a new export, so no handle of the old one names a node of the
// new one.
func TestAnotherBaseGetsAnotherExport(t *testing.T) {
	t.Parallel()
	w := transporttest.NewWorkspace(t, map[string]string{"a": "A"})
	fsid := func() string {
		b, err := os.ReadFile(filepath.Join(w.StateDir, "nfs", "fsid"))
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	attach := func() string {
		a := attachOrSkip(t, w)
		id := fsid()
		if err := a.Detach(t.Context()); err != nil {
			t.Fatal(err)
		}
		return id
	}
	first := attach()
	if again := attach(); again != first {
		t.Fatalf("the same base gets export %x after %x", again, first)
	}
	w.Base = gitpack.Hash(gitpack.Commit, []byte("another"))
	if other := attach(); other == first {
		t.Fatalf("another base keeps export %x", other)
	}
}

// noLock takes no lock, as the store of a daemon that died holds none.
type noLock struct{ upperstore.Disk }

func (noLock) Lock(string) (io.Closer, error) { return io.NopCloser(nil), nil }

func listing(t *testing.T, dir string) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		fi, err := d.Info()
		out[p] = fi.Size()
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// A start for another base commit that finds the mount of an earlier daemon is refused before it opens the upper store,
// because the store wipes itself for another base and the edits that the mount holds would go.
func TestStaleExportUnderAMountKeepsTheUpper(t *testing.T) {
	t.Parallel()
	w := transporttest.NewWorkspace(t, map[string]string{"a": "A"})
	if runtime.GOOS != "darwin" {
		transporttest.SkipOrFail(t, "MOTTE_TEST_REQUIRE_NFS", "the test needs macOS")
	}
	a, err := nfs.New(nfs.Options{Merged: merged.Options{Disk: noLock{upperstore.OSDisk{}}}}).Attach(t.Context(), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Detach(context.Background()) })
	if err := os.WriteFile(filepath.Join(a.Path(), "edit"), []byte("unsaved"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := a.Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	upper := filepath.Join(w.StateDir, "upper")
	before := listing(t, upper)
	other := w
	other.Base = gitpack.Hash(gitpack.Commit, []byte("another"))
	if _, err := nfs.New(nfs.Options{}).Attach(t.Context(), other); !errors.Is(err, transport.ErrUnavailable) {
		t.Fatalf("Attach for another base under a listed mount answers %v, want ErrUnavailable", err)
	}
	if after := listing(t, upper); !maps.Equal(before, after) {
		t.Fatalf("the refused Attach changed the upper store: %v before, %v after", before, after)
	}
}
