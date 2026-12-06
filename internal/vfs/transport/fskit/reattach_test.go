package fskit_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/fskitwire"
	"github.com/majorcontext/motte/internal/vfs/transport"
)

// drive advances the mock clock for every timer that the code under test starts, until done yields. A timer that
// the trap caught as done yielded is still released and run out, so no goroutine of the code stays blocked on it.
func drive[T any](t *testing.T, clk *quartz.Mock, trap *quartz.Trap, done <-chan T) T {
	t.Helper()
	limit, stopLimit := context.WithTimeout(t.Context(), 10*time.Second)
	defer stopLimit()
	runOut := func(call *quartz.Call) {
		call.MustRelease(t.Context())
		for left := call.Duration; left > 0; {
			step := left
			if next, ok := clk.Peek(); ok {
				step = min(step, next)
			}
			clk.Advance(step).MustWait(t.Context())
			left -= step
		}
	}
	for {
		calls := make(chan *quartz.Call, 1)
		ctx, stop := context.WithCancel(limit)
		fin := make(chan struct{})
		go func() {
			defer close(fin)
			if c, err := trap.Wait(ctx); err == nil {
				calls <- c
			}
		}()
		select {
		case v := <-done:
			stop()
			<-fin
			select {
			case c := <-calls:
				runOut(c)
			default:
			}
			return v
		case <-limit.Done():
			t.Fatal("the code under test never finished")
		case call := <-calls:
			stop()
			runOut(call)
		}
	}
}

// reattachRig mounts with a fake module that connects on every mount and returns the connections.
func reattachRig(t *testing.T) (*rig, transport.Attachment, chan *client) {
	t.Helper()
	return reattachRigAt(t, nil)
}

func reattachRigAt(t *testing.T, clk quartz.Clock) (*rig, transport.Attachment, chan *client) {
	t.Helper()
	r := newRig(t)
	if clk != nil {
		r.w.Clock = clk
	}
	conns := make(chan *client, 4)
	r.m.onMount = func(context.Context, string) error { conns <- r.dial(); return nil }
	return r, r.attach(), conns
}

// The extension that ends is not started again, so a daemon that waits for it leaves the volume gone. An edit that
// the daemon acknowledged must read back from the new connection, and the token must stay.
func TestLostConnectionMountsAgainAndKeepsAcknowledgedEdits(t *testing.T) {
	t.Parallel()
	r, att, conns := reattachRig(t)
	first := recv(t, conns)
	n := first.ok(fskitwire.Request{Op: fskitwire.OpCreate, Dir: 2, Type: fskitwire.TypeFile, Name: name("n")}, nil).node()
	first.ok(fskitwire.Request{Op: fskitwire.OpWrite, Node: n}, []byte("bytes"))
	dirty, tok, err := att.Dirty(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = first.c.Close()
	second := recv(t, conns)
	n2 := second.ok(fskitwire.Request{Op: fskitwire.OpLookup, Dir: 2, Name: name("n")}, nil).node()
	if got := second.ok(fskitwire.Request{Op: fskitwire.OpRead, Node: n2, Length: 5}, nil).body; string(got) != "bytes" {
		t.Fatalf("after the new mount n reads %q, want bytes", got)
	}
	if d2, t2, err := att.Dirty(t.Context(), nil); err != nil || !reflect.DeepEqual(d2, dirty) || t2 != tok {
		t.Fatalf("after the new mount dirty is %+v and token %v (%v), want %+v and %v", d2, t2, err, dirty, tok)
	}
	if m := r.m.calls(); len(m) != 2 || m[0] != m[1] || att.Path() != r.w.Target {
		t.Fatalf("mounts %q and path %q, want two mounts at the target", m, att.Path())
	}
}

// A path can refuse a mount for a while with "a file with the same name already exists". After the retry window the
// attachment mounts at a new path and Path reports it.
func TestBusyPathFallsBackToANewPath(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	clk := quartz.NewMock(t)
	trap := clk.Trap().NewTimer()
	defer trap.Close()
	r.w.Clock = clk
	conns := make(chan *client, 4)
	r.m.onMount = func(_ context.Context, dir string) error {
		var same int
		for _, c := range r.m.calls() {
			if strings.HasSuffix(c, " "+r.w.Target) {
				same++
			}
		}
		if dir == r.w.Target && same > 1 {
			return errors.New("a file with the same name already exists")
		}
		conns <- r.dial()
		return nil
	}
	att := r.attach()
	_ = recv(t, conns).c.Close()
	drive(t, clk, trap, conns)
	eventually(t, func() bool { return att.Path() != r.w.Target })
	if p := att.Path(); filepath.Dir(p) != filepath.Join(r.w.StateDir, "mount") {
		t.Fatalf("Path is %q, want a directory under the mount directory of the state", p)
	}
}

// A Detach while a mount is under way ends the retry, mounts nothing more and releases the state.
func TestDetachDuringReattach(t *testing.T) {
	t.Parallel()
	r, att, conns := reattachRig(t)
	entered := make(chan struct{})
	var once sync.Once
	r.m.hook(func(ctx context.Context, _ string) error {
		once.Do(func() { close(entered) })
		<-ctx.Done()
		return ctx.Err()
	})
	_ = recv(t, conns).c.Close()
	recv(t, entered)
	detached := make(chan error, 1)
	go func() { detached <- att.Detach(t.Context()) }()
	if err := recv(t, detached); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(r.socket()); !errors.Is(err, os.ErrNotExist) || len(r.m.calls()) != 2 {
		t.Fatalf("after Detach the socket stat is %v and %d mounts, want no socket and 2", err, len(r.m.calls()))
	}
}

// An unmount that fails with EBUSY right after the loss is transient: the dead mount takes a moment to go.
func TestBusyUnmountAfterLossIsRetried(t *testing.T) {
	t.Parallel()
	clk := quartz.NewMock(t)
	trap := clk.Trap().NewTimer()
	defer trap.Close()
	r, _, conns := reattachRigAt(t, clk)
	var fails atomic.Int32
	r.m.failUnmount(func() error {
		if fails.Add(1) <= 2 {
			return syscall.EBUSY
		}
		return nil
	})
	_ = recv(t, conns).c.Close()
	drive(t, clk, trap, conns)
	if r.m.unmounts != 3 {
		t.Fatalf("%d unmounts, want 2 refused and 1 done before the new mount", r.m.unmounts)
	}
}

// A replacement that connects and ends before the owner looks is a loss too. A supervisor that samples the
// number of live connections never sees it.
func TestReplacementThatDiesIsRecoveredToo(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	conns := make(chan *client, 4)
	var n atomic.Int32
	r.m.onMount = func(context.Context, string) error {
		cl := r.dial()
		if n.Add(1) == 2 {
			_ = cl.c.Close()
		}
		conns <- cl
		return nil
	}
	r.attach()
	_ = recv(t, conns).c.Close()
	recv(t, conns)
	recv(t, conns)
	if got := len(r.m.calls()); got != 3 {
		t.Fatalf("%d mounts, want 3", got)
	}
}

// The window of a recovery ends it whatever is in flight: a mount that never returns does not hold the attachment.
func TestRecoveryEndsWithItsWindow(t *testing.T) {
	t.Parallel()
	clk := quartz.NewMock(t)
	r, _, conns := reattachRigAt(t, clk)
	entered := make(chan struct{})
	var once sync.Once
	r.m.hook(func(ctx context.Context, _ string) error {
		once.Do(func() { close(entered) })
		<-ctx.Done()
		return ctx.Err()
	})
	_ = recv(t, conns).c.Close()
	recv(t, entered)
	for left := time.Minute; left > 0; {
		step := left
		if next, ok := clk.Peek(); ok {
			step = min(step, next)
		}
		clk.Advance(step).MustWait(t.Context())
		left -= step
	}
	eventually(t, func() bool { _, err := os.Stat(r.socket()); return errors.Is(err, os.ErrNotExist) })
}

// A timed-out unmount runs on and no second one starts, and a Detach leaves with its own context without pinning
// the attachment.
func TestOneUnmountInFlightAndDetachLeavesWithItsContext(t *testing.T) {
	t.Parallel()
	clk := quartz.NewMock(t)
	r, att, conns := reattachRigAt(t, clk)
	recv(t, conns)
	first, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	r.m.mu.Lock()
	r.m.unmountCtx = func(context.Context) error {
		if calls.Add(1) == 1 {
			close(first)
			<-release
		}
		return nil
	}
	r.m.mu.Unlock()
	r.m.hook(nil)
	trap := clk.Trap().AfterFunc()
	defer trap.Close()
	r.mu.Lock()
	lost := r.conns[0]
	r.mu.Unlock()
	_ = lost.Close()
	trap.MustWait(t.Context()).MustRelease(t.Context())
	trap.MustWait(t.Context()).MustRelease(t.Context())
	recv(t, first)
	for left := 30 * time.Second; left > 0; {
		step := left
		if next, ok := clk.Peek(); ok {
			step = min(step, next)
		}
		clk.Advance(step).MustWait(t.Context())
		left -= step
	}
	trap.MustWait(t.Context()).MustRelease(t.Context())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- att.Detach(ctx) }()
	cancel()
	if err := recv(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Detach answers %v, want its cancelled context", err)
	}
	close(release)
	if err := att.Detach(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("%d unmount calls ran, want the one that was in flight", n)
	}
}

// A stalled read of the volume ends at the limit of the injected clock, though the caller has no deadline.
func TestStalledReadinessCheckEndsAtTheClockLimit(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	clk := quartz.NewMock(t)
	r.w.Clock = clk
	entered := make(chan struct{})
	var once sync.Once
	r.m.onRead = func(ctx context.Context) error {
		once.Do(func() { close(entered) })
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
		t.Fatalf("Attach answers %v, want unavailable", err)
	}
}

// A parked rollback has an owner: when the unmount works again, the attachment releases the socket and the host
// with no further Attach or Release.
func TestParkedRollbackFinishesItself(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	clk := quartz.NewMock(t)
	trap := clk.Trap().NewTimer()
	defer trap.Close()
	r.w.Clock = clk
	r.m.ready = func() bool { return false }
	var failing atomic.Bool
	failing.Store(true)
	unmounted := make(chan struct{})
	var once sync.Once
	r.m.mu.Lock()
	r.m.unmountCtx = func(context.Context) error {
		if failing.Load() {
			return syscall.EBUSY
		}
		once.Do(func() { close(unmounted) })
		return nil
	}
	r.m.mu.Unlock()
	if err := os.MkdirAll(r.w.StateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	tr := r.transport()
	errc := make(chan error, 1)
	go func() { _, err := tr.Attach(t.Context(), r.w); errc <- err }()
	if err := drive(t, clk, trap, errc); err == nil {
		t.Fatal("Attach answered nil for a volume that is never readable")
	}
	failing.Store(false)
	drive(t, clk, trap, unmounted)
	eventually(t, func() bool { _, err := os.Stat(r.socket()); return errors.Is(err, os.ErrNotExist) })
}

// A mount that was cancelled with its Attach leaves a rollback that fails. The owner retries for one window and
// then waits: no unmount comes after the window, and a later Release finishes the job.
func TestFailedAttachRetriesForOneWindowThenWaitsForRelease(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	clk := quartz.NewMock(t)
	trap := clk.Trap().NewTimer()
	defer trap.Close()
	r.w.Clock = clk
	start := clk.Now()
	var mu sync.Mutex
	var at []time.Duration
	var failing atomic.Bool
	failing.Store(true)
	r.m.onMount = func(context.Context, string) error {
		r.m.mu.Lock()
		r.m.up = true
		r.m.mu.Unlock()
		return context.Canceled
	}
	r.m.mu.Lock()
	r.m.unmountCtx = func(context.Context) error {
		mu.Lock()
		at = append(at, clk.Now().Sub(start))
		mu.Unlock()
		if failing.Load() {
			return syscall.EBUSY
		}
		return nil
	}
	r.m.mu.Unlock()
	if err := os.MkdirAll(r.w.StateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	tr := r.transport()
	errc := make(chan error, 1)
	go func() { _, err := tr.Attach(t.Context(), r.w); errc <- err }()
	if err := drive(t, clk, trap, errc); err == nil {
		t.Fatal("Attach answered nil for a cancelled mount")
	}
	driveUntil(t, clk, trap, start.Add(recoverWindowForTest))
	mu.Lock()
	last := at[len(at)-1]
	mu.Unlock()
	if last > recoverWindowForTest {
		t.Fatalf("an unmount ran at %s, after the window of %s", last, recoverWindowForTest)
	}
	failing.Store(false)
	if held, err := tr.Release(t.Context(), r.w); err != nil || !held {
		t.Fatalf("Release answers %v, %v, want held", held, err)
	}
	if up, _ := r.m.Mounted(""); up {
		t.Fatal("the mount is still listed after Release")
	}
}

// A same-path mount that never returns ends at the cutoff of its phase, and the new path gets the time that is left.
func TestBlockedSamePathMountFallsBackBeforeTheWindowEnds(t *testing.T) {
	t.Parallel()
	clk := quartz.NewMock(t)
	r, _, conns := reattachRigAt(t, clk)
	recv(t, conns)
	entered := make(chan struct{})
	var once sync.Once
	r.m.hook(func(ctx context.Context, dir string) error {
		if strings.Contains(dir, "/mount/") {
			conns <- r.dial()
			return nil
		}
		once.Do(func() { close(entered) })
		<-ctx.Done()
		return ctx.Err()
	})
	r.mu.Lock()
	lost := r.conns[0]
	r.mu.Unlock()
	_ = lost.Close()
	recv(t, entered)
	for left := samePathForTest + time.Second; left > 0; {
		step := left
		if next, ok := clk.Peek(); ok {
			step = min(step, next)
		}
		clk.Advance(step).MustWait(t.Context())
		left -= step
	}
	recv(t, conns)
}

// A Detach that failed leaves the recovery running: the next loss of the module mounts again.
func TestFailedDetachThenDisconnectStillRemounts(t *testing.T) {
	t.Parallel()
	r, att, conns := reattachRig(t)
	first := recv(t, conns)
	var failing atomic.Bool
	failing.Store(true)
	r.m.mu.Lock()
	r.m.unmountCtx = func(context.Context) error {
		if failing.Load() {
			return syscall.EBUSY
		}
		return nil
	}
	r.m.mu.Unlock()
	if err := att.Detach(t.Context()); err == nil {
		t.Fatal("Detach answered nil for a busy mount")
	}
	failing.Store(false)
	_ = first.c.Close()
	recv(t, conns)
}

// A Release that gives up on its context leaves while the owner waits for an unmount, and the unmount stays the only
// one in flight.
func TestReleaseLeavesWithItsContextWhileTheOwnerRetries(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	clk := quartz.NewMock(t)
	trap := clk.Trap().NewTimer()
	defer trap.Close()
	r.w.Clock = clk
	r.m.onMount = func(context.Context, string) error {
		r.m.mu.Lock()
		r.m.up = true
		r.m.mu.Unlock()
		return context.Canceled
	}
	release, entered := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	r.m.mu.Lock()
	r.m.unmountCtx = func(context.Context) error {
		if calls.Add(1) == 2 {
			close(entered)
			<-release
		}
		return syscall.EBUSY
	}
	r.m.mu.Unlock()
	if err := os.MkdirAll(r.w.StateDir, 0o755); err != nil {
		t.Fatal(err)
	}
	tr := r.transport()
	errc := make(chan error, 1)
	go func() { _, err := tr.Attach(t.Context(), r.w); errc <- err }()
	if err := drive(t, clk, trap, errc); err == nil {
		t.Fatal("Attach answered nil for a cancelled mount")
	}
	drive(t, clk, trap, entered)
	rctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { _, err := tr.Release(rctx, r.w); done <- err }()
	stop()
	if err := recv(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Release answers %v, want its cancelled context", err)
	}
	close(release)
	if n := calls.Load(); n != 2 {
		t.Fatalf("%d unmounts started, want the failed one and the one in flight", n)
	}
}

// driveUntil runs out every timer that the code under test starts, until the clock reaches until.
func driveUntil(t *testing.T, clk *quartz.Mock, trap *quartz.Trap, until time.Time) {
	t.Helper()
	limit, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	for clk.Now().Before(until) {
		call, err := trap.Wait(limit)
		if err != nil {
			t.Fatal("the code under test set no timer before the end")
		}
		call.MustRelease(t.Context())
		for left := call.Duration; left > 0; {
			step := left
			if next, ok := clk.Peek(); ok {
				step = min(step, next)
			}
			clk.Advance(step).MustWait(t.Context())
			left -= step
		}
	}
}
