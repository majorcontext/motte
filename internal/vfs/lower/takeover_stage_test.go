//go:build linux && (amd64 || arm64)

package lower

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/stage"
)

func listenTakeover(path string) (*net.UnixListener, error) {
	st, err := StageTakeover(path, stage.Options{})
	if err != nil {
		return nil, err
	}
	if err := st.Commit(); err != nil {
		st.Abort()
		return nil, err
	}
	return st.UnixListener, nil
}

func reaches(t *testing.T, path string, want *net.UnixListener, others ...*net.UnixListener) bool {
	t.Helper()
	c, err := net.Dial("unixpacket", path)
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

func dirWithParentOf(t *testing.T, n int) string {
	t.Helper()
	base := privateDir(t)
	if len(base)+3 > n {
		t.Skipf("the temporary directory %s leaves no room to pad to %d bytes", base, n)
	}
	dir := filepath.Join(base, strings.Repeat("d", n-len(base)-2))
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestAStageThatFailsLeavesTheSocketOfTheOldProcessAnswering(t *testing.T) {
	t.Parallel()
	path := filepath.Join(dirWithParentOf(t, 89), "handoff.sock")
	old, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: path, Net: "unixpacket"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = old.Close() })
	if _, err := StageTakeover(path, stage.Options{}); err == nil {
		t.Fatal("a stage with no room for its name was bound")
	}
	if !reaches(t, path, old) {
		t.Fatal("the socket of the old process stopped answering after a failed stage")
	}
}

func TestTheStagedNameOfAHandoffSocketHasItsOwnPrefixAndFitsAtTheLimit(t *testing.T) {
	t.Parallel()
	dir := dirWithParentOf(t, 88)
	st, err := StageTakeover(filepath.Join(dir, "handoff.sock"), stage.Options{})
	if err != nil {
		t.Fatalf("a stage at a parent of 88 bytes with its slash: %v", err)
	}
	t.Cleanup(st.Abort)
	if names, _ := filepath.Glob(filepath.Join(dir, ".h.*")); len(names) != 1 {
		t.Fatalf("staged names %v, want one with the prefix .h.", names)
	}
	if fi, err := os.Stat(st.Addr().String()); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("the staged socket: %v, %v", fi, err)
	}
}

func TestAStageRefusesAParentThatOthersOrTheGroupCanWrite(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		mode os.FileMode
		ok   bool
	}{{0o700, true}, {0o750, true}, {0o770, false}, {0o755, false}} {
		dir := privateDir(t)
		if err := os.Chmod(dir, c.mode); err != nil {
			t.Fatal(err)
		}
		st, err := StageTakeover(filepath.Join(dir, "h"), stage.Options{})
		if (err == nil) != c.ok {
			t.Errorf("mode %o: %v, want ok %v", c.mode, err, c.ok)
		}
		if st != nil {
			st.Abort()
		}
	}
}

func TestAStageRefusesAPathThatGoDialsAsAnAbstractAddress(t *testing.T) {
	t.Parallel()
	if _, err := StageTakeover("@handoff", stage.Options{}); err == nil {
		t.Fatal("a path that starts with @ was staged")
	}
	if err := stage.CheckPath("handoff socket", "./@handoff"); err != nil {
		t.Fatalf("a file whose name starts with @: %v", err)
	}
}

func TestAStagedTakeoverSocketReplacesTheOldOneOnlyAtTheCommit(t *testing.T) {
	t.Parallel()
	path := filepath.Join(privateDir(t), "handoff.sock")
	old, err := listenTakeover(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = old.Close() })
	st, err := StageTakeover(path, stage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Abort)
	next := st.UnixListener
	t.Cleanup(func() { _ = next.Close() })
	if !reaches(t, path, old, next) {
		t.Fatal("a connect before the commit did not reach the old process alone")
	}
	if err := st.Commit(); err != nil {
		t.Fatal(err)
	}
	if !reaches(t, path, next, old) {
		t.Fatal("a connect after the commit did not reach the new process alone")
	}
}
