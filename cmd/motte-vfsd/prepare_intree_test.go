//go:build linux && (amd64 || arm64)

package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/stage"
	"go.majorcontext.com/motte/internal/vfs/store"
)

type fakeMount struct {
	abandoned, unmounted atomic.Bool
	end                  chan struct{}
}

func (f *fakeMount) Start()         {}
func (f *fakeMount) Abandon() error { f.abandoned.Store(true); return nil }
func (f *fakeMount) Unmount() error { f.unmounted.Store(true); return nil }
func (f *fakeMount) Wait() error {
	if f.end != nil {
		<-f.end
	}
	return nil
}

type rig struct {
	t                  *testing.T
	ctlPath, handoff   string
	oldCtl, oldHandoff *net.UnixListener
	mount              *fakeMount
	served             *net.UnixListener
	ready              bool
	ctlStage           *ctl.Stage
	ln                 net.Listener
	afterAdopt         func()
	nodeLog            string
	preReplays         int
	fresh              bool
	owned              func() error
	sweep              func(o intreeOpts, background bool)
	passedCtl          *os.File
	passedPath         string
	kept               bool
	commitErr          func() error
	preflight          func(*stage.Stage) error
	preflights         int
	ended              func(error)
	wait               func() error
	pauseFn            func(context.Context, int) bool
	teardown           func()
}

func newRig(t *testing.T) *rig {
	t.Helper()
	dir, err := os.MkdirTemp("", "r")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	r := &rig{t: t, ctlPath: filepath.Join(dir, "ctl.sock"), handoff: filepath.Join(dir, "handoff.sock"), mount: &fakeMount{}}
	l, err := ctl.Listen(r.ctlPath, os.Getuid(), os.Getgid())
	if err != nil {
		t.Fatal(err)
	}
	r.oldCtl = l.(*net.UnixListener)
	r.oldCtl.SetUnlinkOnClose(false)
	if r.oldHandoff, err = net.ListenUnix("unixpacket", &net.UnixAddr{Name: r.handoff, Net: "unixpacket"}); err != nil {
		t.Fatal(err)
	}
	r.oldHandoff.SetUnlinkOnClose(false)
	r.nodeLog = filepath.Join(dir, "nodes.log")
	t.Cleanup(func() {
		_ = r.oldCtl.Close()
		_ = r.oldHandoff.Close()
		if r.ln != nil {
			_ = r.ln.Close()
		}
	})
	return r
}

func (r *rig) bindCtl(replace bool) (func() error, *ctl.Stage, error) {
	var err error
	if !replace {
		l, err := ctl.Listen(r.ctlPath, os.Getuid(), os.Getgid())
		if err != nil {
			return nil, nil, err
		}
		r.ln = l
		return func() error { return nil }, nil, nil
	}
	if r.ctlStage, err = ctl.StageReplace(r.ctlPath, os.Getuid(), os.Getgid(), stage.Options{}); err != nil {
		return nil, nil, err
	}
	r.ln = r.ctlStage.UnixListener
	return func() error {
		if r.commitErr != nil {
			if err := r.commitErr(); err != nil {
				return err
			}
		}
		return r.ctlStage.Commit()
	}, r.ctlStage, nil
}

func (r *rig) adoptCtl(f *os.File, offered string) error {
	l, err := adoptControl(f, offered, r.ctlPath)
	if err == nil {
		r.ln = l
	}
	return err
}

func (r *rig) env() intreeEnv {
	return intreeEnv{
		request: func(ctx context.Context, _ string, adopt func(dev, log *os.File, state []byte, ctl *os.File, ctlPath string) (lower.Adopted, bool, error)) (bool, error) {
			if r.fresh {
				return false, nil
			}
			var err error
			if _, r.kept, err = adopt(nil, nil, nil, r.passedCtl, r.passedPath); err != nil {
				return false, err
			}
			r.ready = true
			if r.afterAdopt != nil {
				r.afterAdopt()
			}
			return true, nil
		},
		preReplay: func(string) (*lower.PreReplay, error) { r.preReplays++; return nil, nil },
		adopt: func(context.Context, *os.File, *os.File, []byte, *lower.PreReplay) (mounted, error) {
			return r.mount, nil
		},
		mount:  func(context.Context) (mounted, error) { return r.mount, nil },
		hasLog: func() bool { return true },
		owned:  func() error { return r.ownedErr() },
		pause: func(ctx context.Context, attempt int) bool {
			if r.pauseFn != nil {
				return r.pauseFn(ctx, attempt)
			}
			return attempt < 5
		},
		preflight: func(s *stage.Stage) error {
			r.preflights++
			if r.preflight != nil {
				return r.preflight(s)
			}
			return nil
		},
		serve: func(_ context.Context, ln *net.UnixListener, _ mounted, ended func(error)) {
			r.served, r.ended = ln, ended
		},
		sweep: func(o intreeOpts, background bool) {
			if r.sweep != nil {
				r.sweep(o, background)
			}
		},
	}
}

func (r *rig) ownedErr() error {
	if r.owned == nil {
		return nil
	}
	return r.owned()
}

func TestAFreshMountNeedsTheNodeCacheThatAFollowerWaitedFor(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	r.fresh = true
	r.owned = func() error { return store.ErrNodeCacheOwned }
	if err := r.prepare(); !errors.Is(err, store.ErrNodeCacheOwned) || r.ln != nil {
		t.Fatalf("a mount afresh after a takeover that did not happen, with the cache still owned: error %v, listener %v, want the busy error and no mount", err, r.ln)
	}
}

func (r *rig) prepare() error {
	var err error
	_, r.wait, r.teardown, err = prepareIntree(context.Background(), r.env(), intreeOpts{mnt: filepath.Join(filepath.Dir(r.ctlPath), "mnt"), nodeLog: r.nodeLog, handoffSock: r.handoff, ctlSock: r.ctlPath, uid: os.Getuid()}, true, r.bindCtl, r.adoptCtl)
	if err != nil {
		dropCtl(r.ln, r.ctlStage)
	}
	return err
}

func reaches(t *testing.T, path, network string, want *net.UnixListener, others ...*net.UnixListener) bool {
	t.Helper()
	c, err := net.Dial(network, path)
	if err != nil {
		t.Fatalf("a connect to %s: %v", path, err)
	}
	defer c.Close()
	for _, o := range others {
		if accepted(t, o) {
			return false
		}
	}
	return accepted(t, want)
}

func accepted(t *testing.T, ln *net.UnixListener) bool {
	t.Helper()
	rc, err := ln.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	got := false
	var aerr error
	if err := rc.Control(func(fd uintptr) {
		nfd, _, err := syscall.Accept4(int(fd), syscall.SOCK_NONBLOCK|syscall.SOCK_CLOEXEC)
		switch {
		case err == nil:
			got = true
			_ = syscall.Close(nfd)
		case err != syscall.EAGAIN && err != syscall.EWOULDBLOCK:
			aerr = err
		}
	}); err != nil {
		t.Fatal(err)
	}
	if aerr != nil {
		t.Fatalf("accept: %v", aerr)
	}
	return got
}

func glob(t *testing.T, dir, pattern string) []string {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(dir, pattern))
	if err != nil {
		t.Fatal(err)
	}
	return names
}

func TestAHandoffStageThatFailsAfterTheControlStageLeavesTheOldProcessServing(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	dir := filepath.Dir(r.ctlPath)
	other, err := ctl.StageReplace(r.ctlPath, os.Getuid(), os.Getgid(), stage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(other.Abort)
	if err := os.Chmod(dir, 0o770); err != nil {
		t.Fatal(err)
	}
	err = r.prepare()
	if err == nil {
		t.Fatal("a handoff stage in a directory that its group can write succeeded")
	}
	if r.ctlStage == nil {
		t.Fatalf("the control stage was not bound before the failure: %v", err)
	}
	if !strings.Contains(err.Error(), "handoff socket") {
		t.Fatalf("the failure is not the one of the handoff stage: %v", err)
	}
	if r.ready {
		t.Fatal("the new process answered READY after a failed stage")
	}
	if !r.mount.abandoned.Load() {
		t.Fatal("the adoption was not abandoned")
	}
	if names := glob(t, dir, ".c.*"); len(names) != 1 || filepath.Base(names[0]) != filepath.Base(other.Addr().String()) {
		t.Fatalf("control stages %v, want only the one of the other attempt", names)
	}
	if !reaches(t, r.ctlPath, "unix", r.oldCtl) || !reaches(t, r.handoff, "unixpacket", r.oldHandoff) {
		t.Fatal("the old process does not answer at both paths")
	}
}

func TestAControlRenameThatNeverWorksNeverPublishesTheHandoffSocketAndTheEndOfTheMountRemovesTheStages(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.mount.end = make(chan struct{})
		ino := inodeOf(t, r.handoff)
		r.commitErr = func() error { return errors.New("a rename that fails") }
		if err := r.prepare(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := inodeOf(t, r.handoff); got != ino || r.mount.unmounted.Load() {
			t.Fatalf("handoff inode %d, want %d, unmounted %v: the handoff name moved before the control name", got, ino, r.mount.unmounted.Load())
		}
		_ = r.oldHandoff.Close()
		if c, err := net.Dial("unixpacket", r.handoff); err == nil {
			_ = c.Close()
			t.Fatal("a chained takeover dialled the handoff socket while the control rename was pending")
		}
		close(r.mount.end)
		if err := r.wait(); err != nil {
			t.Fatal(err)
		}
		dir := filepath.Dir(r.ctlPath)
		if names := append(glob(t, dir, ".c.*"), glob(t, dir, ".h.*")...); len(names) != 0 {
			t.Fatalf("the staged names %v stay after the mount ended", names)
		}
		if f, err := r.ctlStage.UnixListener.File(); err != nil {
			t.Fatalf("the committer closed the control listener that its owner closes: %v", err)
		} else {
			_ = f.Close()
		}
	})
}

func TestAHandoffAcceptFailureDropsOnlyTheHandoffRenameAndTheControlRenameGoesOn(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		r.pauseFn = commitPause
		ino := inodeOf(t, r.handoff)
		var failing, swept atomic.Bool
		failing.Store(true)
		r.commitErr = func() error {
			if failing.Load() {
				return errors.New("a rename that fails")
			}
			return nil
		}
		r.sweep = func(_ intreeOpts, background bool) { swept.Store(swept.Load() || background) }
		if err := r.prepare(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		r.ended(errors.New("accept failed"))
		r.ended(nil)
		if names := glob(t, filepath.Dir(r.ctlPath), ".h.*"); len(names) != 0 {
			t.Fatalf("the staged handoff names %v stay after the handoff serve ended", names)
		}
		failing.Store(false)
		time.Sleep(time.Minute)
		synctest.Wait()
		if !swept.Load() || !reaches(t, r.ctlPath, "unix", r.ctlStage.UnixListener, r.oldCtl) || inodeOf(t, r.handoff) != ino {
			t.Fatalf("swept %v: want the control rename to succeed after the handoff serve ended and the handoff name to stay the old one", swept.Load())
		}
		r.teardown()
	})
}

func inodeOf(t *testing.T, path string) uint64 {
	t.Helper()
	var st syscall.Stat_t
	if err := syscall.Stat(path, &st); err != nil {
		t.Fatal(err)
	}
	return st.Ino
}

func TestATakeoverPreparesBothSocketsBeforeReadyAndServesBothAfter(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	dir := filepath.Dir(r.ctlPath)
	r.afterAdopt = func() {
		names := glob(t, dir, ".h.*")
		if len(names) != 1 {
			t.Fatalf("handoff stages at READY: %v", names)
		}
		if fi, err := os.Stat(names[0]); err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("the staged handoff socket: %v, %v", fi, err)
		}
		if names := glob(t, dir, ".c.*"); len(names) != 1 {
			t.Fatalf("control stages at READY: %v", names)
		}
	}
	if err := r.prepare(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.ctlStage.UnixListener.Close(); _ = r.served.Close() })
	if fi, err := os.Stat(r.handoff); err != nil || fi.Mode().Perm() != 0o600 || fi.Mode()&os.ModeSocket == 0 {
		t.Fatalf("the committed handoff socket: %v, %v", fi, err)
	}
	_ = r.oldCtl.Close()
	_ = r.oldHandoff.Close()
	if !reaches(t, r.ctlPath, "unix", r.ctlStage.UnixListener) || !reaches(t, r.handoff, "unixpacket", r.served) {
		t.Fatal("a connect after the old listeners closed did not reach the new process")
	}
	if names := glob(t, dir, ".[ch].*"); len(names) != 0 {
		t.Fatalf("staged names left: %v", names)
	}
}

func TestARefusedNodeLogIsNeverReadBeforeItIsChecked(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	dir := filepath.Dir(r.ctlPath)
	target := filepath.Join(dir, "real.log")
	r.nodeLog = filepath.Join(dir, "link.log")
	if err := os.Symlink(target, r.nodeLog); err != nil {
		t.Fatal(err)
	}
	if err := r.prepare(); !errors.Is(err, errNodeLogOnMount) {
		t.Fatalf("a node log that is a symbolic link: %v", err)
	}
	if err := os.Mkdir(filepath.Join(dir, "mnt"), 0o700); err != nil {
		t.Fatal(err)
	}
	r.nodeLog = filepath.Join(dir, "mnt", "nodes.log")
	if err := r.prepare(); !errors.Is(err, errNodeLogOnMount) {
		t.Fatalf("a node log on the mount: %v", err)
	}
	if r.preReplays != 0 {
		t.Fatalf("the node log was replayed %d times before it was checked", r.preReplays)
	}
	if r.ctlStage != nil {
		t.Fatal("a refused node log still staged a socket")
	}
}

type sweepCall struct {
	background         bool
	ctlNames, hoNames  []string
	handoffIsNewSocket bool
	served             bool
}

func (r *rig) recordSweeps(t *testing.T, calls *[]sweepCall) {
	t.Helper()
	dir := filepath.Dir(r.ctlPath)
	r.sweep = func(o intreeOpts, background bool) {
		c := sweepCall{background: background, ctlNames: glob(t, dir, ".c.*"), hoNames: glob(t, dir, ".h.*"), served: r.served != nil}
		c.handoffIsNewSocket = r.served != nil && reaches(t, r.handoff, "unixpacket", r.served)
		*calls = append(*calls, c)
	}
}

func TestAFreshStartSweepsBeforeItsFirstStageAndATakeoverAfterBothCommits(t *testing.T) {
	t.Parallel()
	var calls []sweepCall
	r := newRig(t)
	r.recordSweeps(t, &calls)
	r.fresh = true
	_ = r.oldCtl.Close()
	_ = r.oldHandoff.Close()
	_ = os.Remove(r.ctlPath)
	_ = os.Remove(r.handoff)
	if err := r.prepare(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.ln.Close(); _ = r.served.Close() })
	if len(calls) != 1 || calls[0].background || len(calls[0].ctlNames)+len(calls[0].hoNames) != 0 || calls[0].served {
		t.Fatalf("a fresh start swept %+v, want one synchronous sweep before any stage", calls)
	}
	calls = nil
	r = newRig(t)
	r.recordSweeps(t, &calls)
	if err := r.prepare(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.ctlStage.UnixListener.Close(); _ = r.served.Close() })
	if len(calls) != 1 || !calls[0].background || len(calls[0].ctlNames)+len(calls[0].hoNames) != 0 || !calls[0].served || !calls[0].handoffIsNewSocket {
		t.Fatalf("a takeover swept %+v, want one background sweep after both commits", calls)
	}
}

func deadSocket(t *testing.T, network, path string) {
	t.Helper()
	l, err := net.ListenUnix(network, &net.UnixAddr{Name: path, Net: network})
	if err != nil {
		t.Fatal(err)
	}
	l.SetUnlinkOnClose(false)
	_ = l.Close()
}

func TestSweepStagesSweepsBothDirectoriesAndRefusesOneThatBreaksItsPolicy(t *testing.T) {
	t.Parallel()
	mk := func() string {
		dir, err := os.MkdirTemp("", "sw")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		return dir
	}
	ctlDir, hoDir := mk(), mk()
	o := intreeOpts{ctlSock: filepath.Join(ctlDir, "ctl.sock"), handoffSock: filepath.Join(hoDir, "handoff.sock"), uid: os.Getuid()}
	deadCtl, deadHo := filepath.Join(ctlDir, ".c.0000000000000001"), filepath.Join(hoDir, ".h.0000000000000002")
	deadSocket(t, "unix", deadCtl)
	deadSocket(t, "unixpacket", deadHo)
	sweepStages(o, false)
	for _, p := range []string{deadCtl, deadHo} {
		if _, err := os.Lstat(p); err == nil {
			t.Errorf("the dead stage %s was kept", p)
		}
	}
	deadSocket(t, "unix", deadCtl)
	deadSocket(t, "unixpacket", deadHo)
	if err := os.Chmod(hoDir, 0o770); err != nil {
		t.Fatal(err)
	}
	sweepStages(o, false)
	if _, err := os.Lstat(deadHo); err != nil {
		t.Errorf("a handoff directory that its group can write was swept: %v", err)
	}
	if _, err := os.Lstat(deadCtl); err == nil {
		t.Error("the control directory was not swept")
	}
}

func TestAFailedSweepOfOneDirectoryDoesNotStopTheStartOrTheOtherSweep(t *testing.T) {
	t.Parallel()
	hoDir, err := os.MkdirTemp("", "sw")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(hoDir) })
	dead := filepath.Join(hoDir, ".h.0000000000000002")
	deadSocket(t, "unixpacket", dead)
	o := intreeOpts{ctlSock: filepath.Join(hoDir, "missing", "ctl.sock"), handoffSock: filepath.Join(hoDir, "handoff.sock"), uid: os.Getuid()}
	sweepStages(o, false)
	if _, err := os.Lstat(dead); err == nil {
		t.Fatal("the sweep of the handoff directory did not run after the control directory failed")
	}
}

func TestAControlListenerThatTheOldProcessPassedIsServedWithNoStagedControlSocket(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	f, err := r.oldCtl.File()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r.passedCtl, r.passedPath = f, r.ctlPath
	if err := r.prepare(); err != nil {
		t.Fatal(err)
	}
	c, err := net.Dial("unix", r.ctlPath)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if names := glob(t, filepath.Dir(r.ctlPath), ".c.*"); len(names) != 0 || r.ctlStage != nil || !r.kept || !accepted(t, r.ln.(*net.UnixListener)) {
		t.Fatalf("staged names %v, control stage %v, kept %v, or the passed listener lacked the connection", names, r.ctlStage, r.kept)
	}
	if _, err := f.Stat(); err != nil {
		t.Fatalf("the adopter closed the descriptor that it borrowed: %v", err)
	}
}

func TestAListenerThatAFallbackTakeoverStagedIsAdoptedByTheNextTakeover(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	if err := r.prepare(); err != nil {
		t.Fatal(err)
	}
	staged := r.ln.(*net.UnixListener)
	if staged.Addr().String() == r.ctlPath {
		t.Fatal("the staged listener reports the published path, so the test proves nothing")
	}
	f, err := staged.File()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r.passedCtl, r.passedPath, r.ln, r.ctlStage = f, r.ctlPath, nil, nil
	if err := r.prepare(); err != nil {
		t.Fatal(err)
	}
	c, err := net.Dial("unix", r.ctlPath)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if !r.kept || r.ctlStage != nil || !accepted(t, r.ln.(*net.UnixListener)) {
		t.Fatalf("the second takeover kept %v with control stage %v, want the passed listener to serve its path", r.kept, r.ctlStage)
	}
}

func TestARelativeControlPathNeverAdoptsAPassedListener(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	f, err := r.oldCtl.File()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if l, err := adoptControl(f, "ctl.sock", "ctl.sock"); err == nil {
		_ = l.Close()
		t.Fatal("a relative control path adopted the passed listener")
	}
}

func TestAPassedDescriptorThatIsNotTheControlListenerGivesWayToTheStagedBind(t *testing.T) {
	t.Parallel()
	elsewhere, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(t.TempDir(), "other.sock"), Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = elsewhere.Close() })
	listening, err := elsewhere.File()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listening.Close() })
	fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	idle := os.NewFile(uintptr(fd), "idle")
	t.Cleanup(func() { _ = idle.Close() })
	notSocket, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = notSocket.Close() })
	cases := []struct {
		name string
		f    *os.File
		path func(*rig) string
	}{
		{"a listener published at another path", listening, func(*rig) string { return "/elsewhere/ctl.sock" }},
		{"a socket that does not listen", idle, func(r *rig) string { return r.ctlPath }},
		{"a descriptor that is no socket", notSocket, func(r *rig) string { return r.ctlPath }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			r.passedCtl, r.passedPath = c.f, c.path(r)
			if err := r.prepare(); err != nil {
				t.Fatal(err)
			}
			if r.kept || r.ctlStage == nil || !reaches(t, r.ctlPath, "unix", r.ctlStage.UnixListener, r.oldCtl) {
				t.Fatal("the control stage was not bound and committed after the passed descriptor was refused")
			}
			if _, err := c.f.Stat(); err != nil {
				t.Fatalf("the adopter closed the descriptor that it borrowed: %v", err)
			}
		})
	}
}

func TestACommitErrorAfterTheOldProcessEndedKeepsTheMountAndCommitsOnALaterTry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t)
		committed := false
		tries := 0
		r.commitErr = func() error {
			if tries++; tries <= 2 {
				return errors.New("a rename that fails")
			}
			return nil
		}
		r.sweep = func(_ intreeOpts, background bool) { committed = committed || background }
		if err := r.prepare(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.ctlStage.UnixListener.Close(); _ = r.served.Close() })
		synctest.Wait()
		if !committed || tries != 3 || r.mount.unmounted.Load() || !reaches(t, r.handoff, "unixpacket", r.served, r.oldHandoff) {
			t.Fatalf("committed %v after %d tries, unmounted %v, want 3 tries, a mount that stays and a handoff socket that reaches the new process", committed, tries, r.mount.unmounted.Load())
		}
	})
}

func TestAPreflightFailureOfEitherStageBeforeReadyRollsTheTakeoverBack(t *testing.T) {
	t.Parallel()
	for _, which := range []string{"control", "handoff"} {
		t.Run(which, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			r.preflight = func(s *stage.Stage) error {
				if isControl := s.UnixListener == r.ctlStage.UnixListener; isControl == (which == "control") {
					return errors.New("a directory that takes no rename")
				}
				return nil
			}
			if err := r.prepare(); err == nil {
				t.Fatal("a takeover whose preflight failed went on")
			}
			if r.ready || r.mount.unmounted.Load() || !r.mount.abandoned.Load() {
				t.Fatalf("ready %v, unmounted %v, abandoned %v: want no READY, no unmount and an abandoned mount", r.ready, r.mount.unmounted.Load(), r.mount.abandoned.Load())
			}
		})
	}
}

func TestAPassedControlListenerNeedsNoControlPreflight(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	f, err := r.oldCtl.File()
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	r.passedCtl, r.passedPath = f, r.ctlPath
	if err := r.prepare(); err != nil {
		t.Fatal(err)
	}
	if r.preflights != 1 {
		t.Fatalf("%d preflights, want 1 (the handoff stage only) because the control listener has no stage", r.preflights)
	}
}

func TestTheRetriesLogOnceAMinuteAfterTheFirstFailureAndStopWhenTheServeEnds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var tries, logged []int
		aborted := 0
		c := newCommitter(intreeEnv{pause: commitPause}, []commitStep{{do: func() error { tries = append(tries, 0); return errors.New("no") }, abort: func() { aborted++ }}}, func() { t.Error("finish ran") })
		c.onFail = func(_ error, attempts int) { logged = append(logged, attempts) }
		c.start()
		time.Sleep(125 * time.Second)
		synctest.Wait()
		if want := []int{1, 7, 9}; !slices.Equal(logged, want) {
			t.Fatalf("failures logged at attempts %v, want %v: the first at once, then one at most each minute", logged, want)
		}
		c.stop()
		n := len(tries)
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		if len(tries) != n || len(logged) != 3 || aborted != 1 {
			t.Fatalf("after the stop: %d tries (was %d), %d logs, %d aborts, want no more tries or logs and one abort", len(tries), n, len(logged), aborted)
		}
	})
}

func TestAStepListEmptiedByADropIsNoSuccess(t *testing.T) {
	t.Parallel()
	c := newCommitter(intreeEnv{}, []commitStep{{name: "handoff", do: func() error { t.Error("a dropped step ran"); return nil }, abort: func() {}}}, func() { t.Error("finish ran with nothing renamed") })
	c.onFail = func(error, int) { t.Error("a failure was logged") }
	c.ended(nil)
	c.start()
}
