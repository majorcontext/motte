package fskit_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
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
	mu         sync.Mutex
	mounts     []string
	unmounts   int
	up         bool
	onMount    func(ctx context.Context, dir string) error
	onUnmount  func() error
	unmountCtx func(context.Context) error
	ready      func() bool
	tableErr   error
	onRead     func(context.Context) error
}

func (f *fakeMounter) Mount(ctx context.Context, url, dir string) error {
	f.mu.Lock()
	f.mounts = append(f.mounts, url+" "+dir)
	hook := f.onMount
	f.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, dir); err != nil {
			return err
		}
	}
	f.mu.Lock()
	f.up = true
	f.mu.Unlock()
	return nil
}

func (f *fakeMounter) Unmount(ctx context.Context, _ string) error {
	f.mu.Lock()
	f.unmounts++
	hook, ctxHook := f.onUnmount, f.unmountCtx
	f.mu.Unlock()
	if ctxHook != nil {
		if err := ctxHook(ctx); err != nil {
			return err
		}
	}
	if hook != nil {
		if err := hook(); err != nil {
			return err
		}
	}
	f.mu.Lock()
	f.up = false
	f.mu.Unlock()
	return nil
}

func (f *fakeMounter) Mounted(string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.up && f.tableErr == nil, f.tableErr
}

func (f *fakeMounter) Readable(ctx context.Context, _ string) error {
	if f.onRead != nil {
		return f.onRead(ctx)
	}
	if f.ready == nil || f.ready() {
		return nil
	}
	return errors.New("not readable")
}

func (f *fakeMounter) failUnmount(h func() error) {
	f.mu.Lock()
	f.onUnmount = h
	f.mu.Unlock()
}

func (f *fakeMounter) hook(h func(context.Context, string) error) {
	f.mu.Lock()
	f.onMount = h
	f.mu.Unlock()
}

func (f *fakeMounter) calls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.mounts...)
}

type rig struct {
	t     *testing.T
	group string
	w     transport.Workspace
	disk  *faultDisk
	m     *fakeMounter
	sync  func() error

	mu    sync.Mutex
	atts  []transport.Attachment
	conns []net.Conn
}

func newRig(t *testing.T) *rig {
	t.Helper()
	group, err := os.MkdirTemp("", "fk")
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{t: t, group: group, w: transporttest.NewWorkspace(t, baseLeaves), disk: &faultDisk{Disk: upperstore.NewFakeDisk()}, m: &fakeMounter{}}
	t.Cleanup(func() {
		for _, a := range r.atts {
			_ = a.Detach(context.Background())
		}
		for _, c := range r.conns {
			_ = c.Close()
		}
		_ = os.RemoveAll(group)
	})
	return r
}

func (r *rig) transport() *fskit.Transport {
	return fskit.New(fskit.Options{GroupDir: r.group, Merged: merged.Options{Disk: r.disk, Dir: "/u", Boot: "b1"}, Mounter: r.m, SyncFS: r.sync})
}

func (r *rig) socket() string { return filepath.Join(r.group, fskitwire.SocketName("vol")) }

func (r *rig) dial() *client {
	r.t.Helper()
	c, err := net.Dial("unix", r.socket())
	if err != nil {
		r.t.Fatal(err)
	}
	r.mu.Lock()
	r.conns = append(r.conns, c)
	r.mu.Unlock()
	cl := newClient(r.t, c)
	cl.hello()
	return cl
}

func (r *rig) attach() transport.Attachment { return r.attachWith(r.transport()) }

func (r *rig) attachWith(tr *fskit.Transport) transport.Attachment {
	r.t.Helper()
	att, err := tr.Attach(r.t.Context(), r.w)
	if err != nil {
		r.t.Fatal(err)
	}
	r.mu.Lock()
	r.atts = append(r.atts, att)
	r.mu.Unlock()
	return att
}

// A transport that mounts before it listens makes the module fail on its first connect, and one that leaves its
// socket behind blocks the next attach of the workspace.
func TestAttachServesThenMountsAndDetachUndoesBoth(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.m.onMount = func(context.Context, string) error { r.dial(); return nil }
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
	r.m.onMount = func(context.Context, string) error { return errors.New("no module") }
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
		name  string
		polls int
		want  error
	}{{"readable on the second look", 2, nil}, {"never readable", 1 << 30, transport.ErrUnavailable}} {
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
			err := drive(t, clk, trap, errc)
			if !errors.Is(err, tc.want) {
				t.Fatalf("Attach answers %v, want %v", err, tc.want)
			}
		})
	}
}

// A mount command that never returns must not hold Attach when the caller sets no deadline.
func TestAMountThatNeverReturnsEndsAfterThirtySeconds(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	clk := quartz.NewMock(t)
	trap := clk.Trap().AfterFunc()
	ctx, stop := context.WithCancel(t.Context())
	released := make(chan struct{})
	defer func() { stop(); <-released; trap.Close() }()
	go func() {
		defer close(released)
		for {
			c, err := trap.Wait(ctx)
			if err != nil {
				return
			}
			c.MustRelease(ctx)
		}
	}()
	r.w.Clock = clk
	entered := make(chan struct{})
	r.m.onMount = func(ctx context.Context, _ string) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}
	errc := make(chan error, 1)
	go func() { _, err := r.transport().Attach(t.Context(), r.w); errc <- err }()
	recv(t, entered)
	for left := 30 * time.Second; left > 0; {
		step := left
		if next, ok := clk.Peek(); ok {
			step = min(step, next)
		}
		clk.Advance(step).MustWait(t.Context())
		left -= step
	}
	if err := recv(t, errc); !errors.Is(err, transport.ErrUnavailable) {
		t.Fatalf("Attach answers %v, want ErrUnavailable", err)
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
		if up, _ := r.m.Mounted(""); r.m.unmounts != 0 || !up || att.Path() != r.w.Target {
			t.Fatalf("after failed flushes there are %d unmounts, mounted %v and path %q, want the mount kept at the target", r.m.unmounts, up, att.Path())
		}
	})
}

func TestValidateRefusesWhatCannotHaveASocket(t *testing.T) {
	t.Parallel()
	for name, tr := range map[string]*fskit.Transport{
		"no group":        fskit.New(fskit.Options{}),
		"a long group":    fskit.New(fskit.Options{GroupDir: "/" + strings.Repeat("g", 90)}),
		"a bad workspace": fskit.New(fskit.Options{GroupDir: "/tmp"}),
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

// recv returns the next value of ch, and fails the test when none comes.
func recv[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	select {
	case v := <-ch:
		return v
	case <-ctx.Done():
		t.Fatal("nothing came")
		panic("unreachable")
	}
}

// Release unmounts what a dead process left and keeps the state, as direct keeps it. Remove deletes the state.
func TestReleaseAndRemove(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	tr := r.transport()
	r.m.up = true
	if err := os.MkdirAll(r.w.StateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(r.socket(), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	held, err := tr.Release(t.Context(), r.w)
	if _, serr := os.Stat(r.socket()); err != nil || !held || r.m.unmounts != 1 || !errors.Is(serr, os.ErrNotExist) {
		t.Fatalf("Release answers %v, %v after %d unmounts and socket stat %v, want held and unmounted without a socket", held, err, r.m.unmounts, serr)
	}
	if err := tr.Remove(t.Context(), r.w); err != nil {
		t.Fatal(err)
	}
	if held, err := tr.Release(t.Context(), r.w); err != nil || held {
		t.Fatalf("after Remove Release answers %v, %v, want not held", held, err)
	}
}

// A rollback whose unmount fails must leave the server, the store and the path alone, because the mount still
// reaches them. The next Release finishes the job.
func TestFailedRollbackKeepsTheServerUntilReleased(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	clk := quartz.NewMock(t)
	trap := clk.Trap().NewTimer()
	defer trap.Close()
	r.w.Clock = clk
	r.m.ready = func() bool { return false }
	r.m.failUnmount(func() error { return syscall.EBUSY })
	if err := os.MkdirAll(r.w.StateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	tr := r.transport()
	errc := make(chan error, 1)
	go func() { _, err := tr.Attach(t.Context(), r.w); errc <- err }()
	if err := drive(t, clk, trap, errc); err == nil {
		t.Fatal("Attach answered nil for a volume that is never readable")
	}
	trap.Close()
	r.dial()
	r.m.failUnmount(nil)
	if held, err := tr.Release(t.Context(), r.w); err != nil || !held {
		t.Fatalf("Release answers %v, %v, want held", held, err)
	}
	if _, err := os.Stat(r.socket()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("after Release the socket stat is %v, want no socket", err)
	}
	r.m.ready = nil
	if err := r.attachWith(tr).Detach(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// A mount(8) that creates the mount and then dies leaves a live mount, so rollback must unmount it.
func TestMountThatFailsAfterCreatingItIsUnmounted(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.m.onMount = func(context.Context, string) error {
		r.m.mu.Lock()
		r.m.up = true
		r.m.mu.Unlock()
		return context.Canceled
	}
	if _, err := r.transport().Attach(t.Context(), r.w); err == nil {
		t.Fatal("Attach answered nil for a failed mount")
	}
	if up, _ := r.m.Mounted(""); up {
		t.Fatal("the mount that the failed Mount created is still listed after rollback")
	}
}

// Release reads the mount table, and an error of that read is an error of Release, not an absent mount.
func TestReleaseReportsATableFailure(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	if err := os.MkdirAll(r.w.StateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	r.m.tableErr = errors.New("getfsstat: EIO")
	if _, err := r.transport().Release(t.Context(), r.w); err == nil {
		t.Fatal("Release answered nil when it could not read the mount table")
	}
}

// A readiness check that never returns must not hold Attach: the context of the caller ends it, and the rollback
// then unmounts.
func TestReadinessCheckLeavesWithItsContext(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	entered := make(chan struct{})
	r.m.onRead = func(ctx context.Context) error {
		close(entered)
		<-ctx.Done()
		return ctx.Err()
	}
	ctx, cancel := context.WithCancel(t.Context())
	errc := make(chan error, 1)
	go func() { _, err := r.transport().Attach(ctx, r.w); errc <- err }()
	recv(t, entered)
	cancel()
	if err := recv(t, errc); !errors.Is(err, context.Canceled) || r.m.unmounts != 1 {
		t.Fatalf("Attach answers %v after %d unmounts, want a cancelled context and 1 unmount", err, r.m.unmounts)
	}
}

const (
	recoverWindowForTest = 60 * time.Second
	samePathForTest      = 30 * time.Second
)
