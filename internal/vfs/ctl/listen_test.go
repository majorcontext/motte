//go:build linux

package ctl_test

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/stage"
)

func socketDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "cs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func accepts(t *testing.T, l net.Listener) bool {
	t.Helper()
	if st, ok := l.(*ctl.Stage); ok {
		l = st.UnixListener
	}
	rc, err := l.(*net.UnixListener).SyscallConn()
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

func dials(t *testing.T, path string, on net.Listener, others ...net.Listener) {
	t.Helper()
	c, err := net.Dial("unix", path)
	if err != nil {
		t.Fatalf("a connect to %s: %v", path, err)
	}
	defer c.Close()
	if !accepts(t, on) {
		t.Fatal("the listener did not get the connection")
	}
	for _, o := range others {
		if accepts(t, o) {
			t.Fatal("another listener got the connection")
		}
	}
}

func bind(t *testing.T, path string) net.Listener {
	t.Helper()
	l, err := ctl.Listen(path, os.Getuid(), os.Getgid())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l
}

func newStage(t *testing.T, path string) *ctl.Stage {
	t.Helper()
	s, err := ctl.StageReplace(path, os.Getuid(), os.Getgid(), stage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Abort(); _ = s.Close() })
	return s
}

func dirOfLen(t *testing.T, n int) string {
	t.Helper()
	base, err := os.MkdirTemp("/tmp", "c")
	if err != nil {
		t.Skipf("no short fixture base: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(base) })
	if n-len(base)-2 < 1 {
		t.Skipf("the temporary directory %s leaves no room to pad to %d bytes", base, n)
	}
	dir := filepath.Join(base, strings.Repeat("d", n-len(base)-2))
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func stagedNames(t *testing.T, dir string) int {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(dir, ".c.*"))
	if err != nil {
		t.Fatal(err)
	}
	return len(names)
}

func TestStageReplaceKeepsTheOldServerAndTakesTheNewConnections(t *testing.T) {
	t.Parallel()
	path := filepath.Join(socketDir(t), "ctl.sock")
	old := bind(t, path)
	old.(*net.UnixListener).SetUnlinkOnClose(false)
	st := newStage(t, path)
	dials(t, path, old, st)
	if err := st.Commit(); err != nil {
		t.Fatal(err)
	}
	dials(t, path, st, old)
	_ = old.Close()
	dials(t, path, st)
}

func TestAnAbortedStageKeepsALaterStageAndACommittedStageIsNotAborted(t *testing.T) {
	t.Parallel()
	dir := socketDir(t)
	path := filepath.Join(dir, "ctl.sock")
	old := bind(t, path)
	old.(*net.UnixListener).SetUnlinkOnClose(false)
	first := newStage(t, path)
	second := newStage(t, path)
	if n := stagedNames(t, dir); n != 2 {
		t.Fatalf("%d staging names, want 2", n)
	}
	first.Abort()
	first.Abort()
	if n := stagedNames(t, dir); n != 1 {
		t.Fatalf("%d staging names after the abort of the first, want the one of the second", n)
	}
	dials(t, path, old, second)
	if err := second.Commit(); err != nil {
		t.Fatalf("the commit of the later stage after the abort of the first: %v", err)
	}
	second.Abort()
	dials(t, path, second, old)
	if err := first.Commit(); err == nil {
		t.Fatal("an aborted stage committed")
	}
}

func TestAStageTriesAnotherNameWhenOneIsTaken(t *testing.T) {
	t.Parallel()
	dir := socketDir(t)
	taken := filepath.Join(dir, ".c.taken")
	if err := os.WriteFile(taken, []byte("other"), 0o600); err != nil {
		t.Fatal(err)
	}
	names := []string{".c.taken", ".c.free"}
	st, err := ctl.StageWith(filepath.Join(dir, "ctl.sock"), os.Getuid(), os.Getgid(), func() (string, error) {
		n := names[0]
		names = names[1:]
		return n, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	st.Abort()
	if b, err := os.ReadFile(taken); err != nil || string(b) != "other" {
		t.Fatalf("the name of another attempt after an abort: %q, %v", b, err)
	}
}

func TestAStageNamesItsSiblingInTheParentThatTheKernelResolves(t *testing.T) {
	t.Parallel()
	dir := socketDir(t)
	real := filepath.Join(dir, "real", "sub")
	if err := os.MkdirAll(real, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, filepath.Join(dir, "link")); err != nil {
		t.Fatal(err)
	}
	path := dir + "/link/../ctl.sock"
	st := newStage(t, path)
	if n := stagedNames(t, filepath.Join(dir, "real")); n != 1 {
		t.Fatalf("%d staging names where the rename lands, want 1", n)
	}
	if n := stagedNames(t, dir); n != 0 {
		t.Fatalf("%d staging names in the cleaned parent, want 0", n)
	}
	if err := st.Commit(); err != nil {
		t.Fatalf("the commit through a symbolic link and a dot dot: %v", err)
	}
	if fi, err := os.Stat(filepath.Join(dir, "real", "ctl.sock")); err != nil || fi.Mode()&os.ModeSocket == 0 {
		t.Fatalf("the committed socket: %v, %v", fi, err)
	}
}

func TestTheStagingLimitIsTheParentAndTheLiveLimitIsThePath(t *testing.T) {
	t.Parallel()
	fits := dirOfLen(t, 107-19)
	st := newStage(t, filepath.Join(fits, "ctl.sock"))
	if err := st.Commit(); err != nil {
		t.Fatalf("the commit of a stage at the limit: %v", err)
	}
	over := dirOfLen(t, 107-19+1)
	if _, err := ctl.StageReplace(filepath.Join(over, "ctl.sock"), os.Getuid(), os.Getgid(), stage.Options{}); err == nil {
		t.Fatal("a stage one byte over the limit was bound")
	}
	if n := stagedNames(t, over); n != 0 {
		t.Fatalf("%d staging names after a refused stage", n)
	}
	short := socketDir(t)
	for _, c := range []struct {
		name string
		path string
		ok   bool
	}{
		{"107 bytes", short + "/" + strings.Repeat("b", 107-len(short)-1), true},
		{"108 bytes", short + "/" + strings.Repeat("b", 108-len(short)-1), false},
		{"long parent", over + "/" + strings.Repeat("b", 107-len(over)-1), true},
		{"longer parent", over + "/" + strings.Repeat("b", 108-len(over)-1), false},
	} {
		if err := ctl.CheckPath(c.path); (err == nil) != c.ok {
			t.Errorf("%s: CheckPath = %v, want ok %v", c.name, err, c.ok)
		}
	}
	if err := ctl.CheckStagePath(short + "/" + strings.Repeat("b", 120)); err != nil {
		t.Fatalf("a long basename refused by the staging check: %v", err)
	}
	live := short + "/" + strings.Repeat("b", 107-len(short)-1)
	l := bind(t, live)
	dials(t, live, l)
}

func TestListenRefusesANameThatAStageOrTheGuardCouldTake(t *testing.T) {
	t.Parallel()
	for _, name := range []string{".c.0123456789abcdef", ".h.0123456789abcdef", ".stage.lock"} {
		dir := socketDir(t)
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte("kept"), 0o600); err != nil {
			t.Fatal(err)
		}
		if l, err := ctl.Listen(path, os.Getuid(), os.Getgid()); err == nil {
			_ = l.Close()
			t.Errorf("%s: a live socket was bound at a name that is reserved", name)
		}
		if b, err := os.ReadFile(path); err != nil || string(b) != "kept" {
			t.Errorf("%s: the existing entry was touched: %q, %v", name, b, err)
		}
		if st, err := ctl.StageReplace(path, os.Getuid(), os.Getgid(), stage.Options{}); err == nil {
			st.Abort()
			t.Errorf("%s: a stage was bound for a reserved live name", name)
		}
	}
}
