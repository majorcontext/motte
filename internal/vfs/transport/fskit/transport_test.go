package fskit_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/fskitwire"
	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/transport/fskit"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

// fakeMounter stands in for mount(8): it records the calls and runs the hook of each.
type fakeMounter struct {
	mu        sync.Mutex
	mounts    []string
	unmounts  int
	onMount   func(url, dir string) error
	onUnmount func() error
	ready     func() bool
}

func (f *fakeMounter) Mount(_ context.Context, url, dir string) error {
	f.mu.Lock()
	f.mounts = append(f.mounts, url+" "+dir)
	f.mu.Unlock()
	if f.onMount != nil {
		return f.onMount(url, dir)
	}
	return nil
}

func (f *fakeMounter) Unmount(context.Context, string) error {
	f.mu.Lock()
	f.unmounts++
	f.mu.Unlock()
	if f.onUnmount != nil {
		return f.onUnmount()
	}
	return nil
}

func (f *fakeMounter) Mounted(string) (bool, error) { return f.ready == nil || f.ready(), nil }

type rig struct {
	t     *testing.T
	group string
	w     transport.Workspace
	disk  *faultDisk
	m     *fakeMounter
	sync  func() error
}

func newRig(t *testing.T) *rig {
	t.Helper()
	group, err := os.MkdirTemp("", "fk")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(group) })
	return &rig{t: t, group: group, w: transporttest.NewWorkspace(t, baseLeaves), disk: &faultDisk{Disk: upperstore.NewFakeDisk()}, m: &fakeMounter{}}
}

func (r *rig) transport() fskit.Transport {
	return fskit.Transport{Group: r.group, Merged: merged.Options{Disk: r.disk, Dir: "/u", Boot: "b1"}, Mounter: r.m, SyncFS: r.sync}
}

func (r *rig) socket() string { return filepath.Join(r.group, fskitwire.SocketName("vol")) }

func (r *rig) dial() *client {
	r.t.Helper()
	c, err := net.Dial("unix", r.socket())
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { _ = c.Close() })
	cl := newClient(r.t, c)
	cl.hello()
	return cl
}

func (r *rig) attach() transport.Attachment {
	r.t.Helper()
	att, err := r.transport().Attach(r.t.Context(), r.w)
	if err != nil {
		r.t.Fatal(err)
	}
	return att
}

// A transport that mounts before it listens makes the module fail on its first connect, and one that leaves its
// socket behind blocks the next attach of the workspace.
func TestAttachServesThenMountsAndDetachUndoesBoth(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.m.onMount = func(string, string) error { r.dial(); return nil }
	att := r.attach()
	if want := "motte://vol " + r.w.Target; len(r.m.mounts) != 1 || r.m.mounts[0] != want || att.Path() != r.w.Target {
		t.Fatalf("mounts %q and path %q, want %q at the target", r.m.mounts, att.Path(), want)
	}
	for range 2 {
		if err := att.Detach(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(r.socket()); !errors.Is(err, os.ErrNotExist) || r.m.unmounts != 1 {
		t.Fatalf("after Detach the socket stat is %v and %d unmounts, want no socket and 1", err, r.m.unmounts)
	}
}

// A mount that fails must leave nothing: not the socket and not the lock of the store, which a second attach needs.
func TestFailedMountLeavesNothing(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.m.onMount = func(string, string) error { return errors.New("no module") }
	if _, err := r.transport().Attach(t.Context(), r.w); err == nil {
		t.Fatal("Attach answered nil for a failed mount")
	}
	if _, err := os.Stat(r.socket()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the socket stays: %v", err)
	}
	r.m.onMount = nil
	if err := r.attach().Detach(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// Attach returns only when Path is readable, and gives up after 30 seconds with ErrUnavailable.
func TestAttachWaitsUntilThePathIsReadable(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		polls  int
		timers int
		want   error
	}{{"readable on the second look", 2, 1, nil}, {"never readable", 1 << 30, 600, transport.ErrUnavailable}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			clk := quartz.NewMock(t)
			trap := clk.Trap().NewTimer()
			defer trap.Close()
			r.w.Clock = clk
			var polls int
			r.m.ready = func() bool { polls++; return polls >= tc.polls }
			errc := make(chan error, 1)
			go func() {
				att, err := r.transport().Attach(t.Context(), r.w)
				if err == nil {
					err = att.Detach(t.Context())
				}
				errc <- err
			}()
			for range tc.timers {
				trap.MustWait(t.Context()).MustRelease(t.Context())
				clk.Advance(50 * time.Millisecond).MustWait(t.Context())
			}
			if err := <-errc; !errors.Is(err, tc.want) {
				t.Fatalf("Attach answers %v, want %v", err, tc.want)
			}
		})
	}
}

// sync(2) makes the kernel send its cached writes, and the server must answer them while Barrier waits. A Barrier
// that skips sync(2) leaves the file out of the dirty set.
func TestBarrierLetsTheServerAnswerTheWritesOfSync(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.sync = func() error {
		cl := r.dial()
		n := cl.ok(fskitwire.Request{Op: fskitwire.OpCreate, Dir: 2, Type: fskitwire.TypeFile, Name: name("n")}, nil).node()
		cl.ok(fskitwire.Request{Op: fskitwire.OpWrite, Node: n}, []byte("bytes"))
		return nil
	}
	att := r.attach()
	if err := att.Barrier(t.Context()); err != nil {
		t.Fatal(err)
	}
	if es, _, err := att.Dirty(t.Context(), nil); err != nil || len(es) != 1 || es[0].Path != "n" {
		t.Fatalf("after Barrier the dirty set is %+v, %v, want n", es, err)
	}
}

// A Detach that fails keeps the server running, and a retry repeats only the step that failed.
func TestDetachRetriesWhatFailed(t *testing.T) {
	t.Parallel()
	t.Run("unmount", func(t *testing.T) {
		t.Parallel()
		r := newRig(t)
		att := r.attach()
		r.m.onUnmount = func() error { return errors.New("busy") }
		if err := att.Detach(t.Context()); err == nil {
			t.Fatal("Detach answered nil for a busy mount")
		}
		r.dial()
		r.m.onUnmount = nil
		if err := att.Detach(t.Context()); err != nil || r.m.unmounts != 2 {
			t.Fatalf("the retry answers %v after %d unmounts, want nil after 2", err, r.m.unmounts)
		}
	})
	t.Run("flush", func(t *testing.T) {
		t.Parallel()
		r := newRig(t)
		att := r.attach()
		r.disk.failAt.Store(r.disk.syncs.Load() + 1)
		for range 2 {
			if err := att.Detach(t.Context()); err == nil {
				t.Fatal("Detach answered nil for a failed flush")
			}
			r.dial()
		}
		if r.m.unmounts != 1 {
			t.Fatalf("%d unmounts, want the retry to leave the unmounted volume alone", r.m.unmounts)
		}
	})
}

func TestValidateRefusesWhatCannotHaveASocket(t *testing.T) {
	t.Parallel()
	for name, tr := range map[string]fskit.Transport{
		"no group":        {},
		"a long group":    {Group: "/" + strings.Repeat("g", 90)},
		"a bad workspace": {Group: "/tmp"},
	} {
		w := transporttest.NewWorkspace(t, nil)
		if name == "a bad workspace" {
			w.StateDir = filepath.Join(filepath.Dir(w.StateDir), "has space")
		}
		if err := tr.Validate(w); !errors.Is(err, transport.ErrInvalid) {
			t.Errorf("%s: Validate answers %v, want ErrInvalid", name, err)
		}
		if _, err := tr.Attach(t.Context(), w); !errors.Is(err, transport.ErrInvalid) {
			t.Errorf("%s: Attach answers %v, want ErrInvalid", name, err)
		}
	}
}
