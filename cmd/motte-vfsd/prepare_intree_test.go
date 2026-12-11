//go:build linux && (amd64 || arm64)

package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/lower"
)

type fakeMount struct{ abandoned, unmounted atomic.Bool }

func (f *fakeMount) Start()         {}
func (f *fakeMount) Abandon() error { f.abandoned.Store(true); return nil }
func (f *fakeMount) Unmount() error { f.unmounted.Store(true); return nil }
func (f *fakeMount) Wait() error    { return nil }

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
	t.Cleanup(func() { _ = r.oldCtl.Close(); _ = r.oldHandoff.Close() })
	return r
}

func (r *rig) bindCtl(replace bool) (func() error, error) {
	var err error
	if r.ctlStage, err = ctl.StageReplace(r.ctlPath, os.Getuid(), os.Getgid()); err != nil {
		return nil, err
	}
	r.ln = r.ctlStage.UnixListener
	return r.ctlStage.Commit, nil
}

func (r *rig) env() intreeEnv {
	return intreeEnv{
		request: func(ctx context.Context, _ string, adopt func(dev, log *os.File, state []byte) (lower.Adopted, error)) (bool, error) {
			if _, err := adopt(nil, nil, nil); err != nil {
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
		serve:  func(_ context.Context, ln *net.UnixListener, _ mounted) { r.served = ln },
	}
}

func (r *rig) prepare() error {
	_, _, err := prepareIntree(context.Background(), r.env(), intreeOpts{mnt: filepath.Join(filepath.Dir(r.ctlPath), "mnt"), nodeLog: r.nodeLog, handoffSock: r.handoff}, true, r.bindCtl)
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
	other, err := ctl.StageReplace(r.ctlPath, os.Getuid(), os.Getgid())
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
	if !strings.Contains(err.Error(), "takeover socket") {
		t.Fatalf("the failure is not the one of the handoff stage: %v", err)
	}
	if r.ready {
		t.Fatal("the new process answered READY after a failed stage")
	}
	if !r.mount.abandoned.Load() {
		t.Fatal("the adoption was not abandoned")
	}
	if names := glob(t, dir, ".c.*"); len(names) != 1 || names[0] != other.Addr().String() {
		t.Fatalf("control stages %v, want only the one of the other attempt", names)
	}
	if !reaches(t, r.ctlPath, "unix", r.oldCtl) || !reaches(t, r.handoff, "unixpacket", r.oldHandoff) {
		t.Fatal("the old process does not answer at both paths")
	}
}

func TestAFailedControlRenameNeverReplacesTheHandoffSocket(t *testing.T) {
	t.Parallel()
	r := newRig(t)
	dir := filepath.Dir(r.ctlPath)
	_ = r.oldCtl.Close()
	if err := os.Remove(r.ctlPath); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(r.ctlPath, "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := r.prepare(); err == nil {
		t.Fatal("a control rename over a directory succeeded")
	}
	if !r.mount.unmounted.Load() {
		t.Fatal("the mount was not unmounted after the rename failed")
	}
	if names := glob(t, dir, ".[ch].*"); len(names) != 0 {
		t.Fatalf("staged names left: %v", names)
	}
	if !reaches(t, r.handoff, "unixpacket", r.oldHandoff) {
		t.Fatal("the handoff socket was replaced after the control rename failed")
	}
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
