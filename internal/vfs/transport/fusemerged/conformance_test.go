//go:build linux

package fusemerged_test

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/transport/direct"
	"github.com/majorcontext/motte/internal/vfs/transport/fusemerged"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

func TestTransportConformance(t *testing.T) {
	t.Parallel()
	requireKernelMount(t)
	transporttest.Run(t, func(*testing.T) transport.Transport {
		d := &faultDisk{}
		return faulty{fusemerged.Transport{DirectMount: true, Direct: direct.Transport{Merged: merged.Options{Disk: d}}}, d}
	})
}

type faultDisk struct {
	upperstore.OSDisk
	mu     sync.Mutex
	syncs  int
	failAt int
}

func (d *faultDisk) Point(name string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if name == upperstore.PointBeforeSegmentFsync {
		d.syncs++
		if d.failAt > 0 && d.syncs >= d.failAt {
			return errors.New("injected fsync failure")
		}
	}
	return nil
}

type faulty struct {
	fusemerged.Transport
	disk *faultDisk
}

func (f faulty) FailDetach(t *testing.T, a transport.Attachment) func() {
	t.Cleanup(func() { _ = unix.Unmount(a.Path(), unix.MNT_DETACH) })
	f.disk.mu.Lock()
	f.disk.failAt = f.disk.syncs + 2
	f.disk.mu.Unlock()
	return nil
}

func TestReleaseUnmountsAStaleMount(t *testing.T) {
	t.Parallel()
	requireKernelMount(t)
	w := transporttest.NewWorkspace(t, map[string]string{"a": "A"})
	tr := fusemerged.Transport{DirectMount: true}
	if _, err := tr.Attach(t.Context(), w); err != nil {
		t.Fatal(err)
	}
	if held, err := tr.Release(t.Context(), w); err != nil || !held {
		t.Fatalf("Release = %v, %v, want true, nil", held, err)
	}
	if mounted(t, w.Target) {
		t.Fatal("the target is still mounted after Release")
	}
}

func mounted(t *testing.T, target string) bool {
	t.Helper()
	b, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		t.Fatal(err)
	}
	return strings.Contains(string(b), " "+target+" ")
}

func requireKernelMount(t *testing.T) {
	t.Helper()
	if f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0); err != nil {
		transporttest.SkipOrFail(t, "the test needs /dev/fuse: "+err.Error())
	} else {
		_ = f.Close()
	}
	if !hasCapSysAdmin() {
		transporttest.SkipOrFail(t, "the test needs CAP_SYS_ADMIN")
	}
}

func TestDetachRefusedWhileAFileIsOpen(t *testing.T) {
	t.Parallel()
	requireKernelMount(t)
	w := transporttest.NewWorkspace(t, map[string]string{"a": "A"})
	att, err := fusemerged.Transport{DirectMount: true}.Attach(t.Context(), w)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(filepath.Join(att.Path(), "a"))
	if err != nil {
		t.Fatal(err)
	}
	if err := att.Detach(t.Context()); !errors.Is(err, transport.ErrUnavailable) {
		t.Fatalf("Detach with an open file = %v, want ErrUnavailable", err)
	}
	_ = f.Close()
	if err := att.Detach(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func (faulty) InvalidWorkspace(w transport.Workspace) transport.Workspace {
	w.StateDir = ""
	return w
}

func hasCapSysAdmin() bool {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return false
	}
	for _, l := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(l, "CapEff:"); ok {
			n, err := strconv.ParseUint(strings.TrimSpace(v), 16, 64)
			return err == nil && n&(1<<unix.CAP_SYS_ADMIN) != 0
		}
	}
	return false
}
