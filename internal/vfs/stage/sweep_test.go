//go:build linux

package stage_test

import (
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/internal/vfs/stage"
)

func privateDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "sw")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func bound(t *testing.T, network, path string, live bool) {
	t.Helper()
	l, err := net.ListenUnix(network, &net.UnixAddr{Name: path, Net: network})
	if err != nil {
		t.Fatal(err)
	}
	l.SetUnlinkOnClose(false)
	if live {
		t.Cleanup(func() { _ = l.Close() })
		return
	}
	_ = l.Close()
}

type logs struct{ info, warn []string }

func (l *logs) opts(uids ...int) stage.Options {
	if len(uids) == 0 {
		uids = []int{os.Getuid()}
	}
	return stage.Options{
		Uids: uids,
		Info: func(f string, a ...any) { l.info = append(l.info, fmt.Sprintf(f, a...)) },
		Warn: func(f string, a ...any) { l.warn = append(l.warn, fmt.Sprintf(f, a...)) },
	}
}

func both(dir string, live ...string) []stage.Target {
	l := append(live, "")
	return []stage.Target{
		{Dir: dir, Kind: stage.Control, Mask: 0o007, Live: l[0]},
		{Dir: dir, Kind: stage.Handoff, Mask: 0o007},
	}
}

func hex(c string) string { return strings.Repeat(c, 16) }

func present(dir, name string) bool {
	_, err := os.Lstat(filepath.Join(dir, name))
	return err == nil
}

func listening(t *testing.T, network, path string, backlog int) {
	t.Helper()
	l, err := net.ListenUnix(network, &net.UnixAddr{Name: path, Net: network})
	if err != nil {
		t.Fatal(err)
	}
	l.SetUnlinkOnClose(false)
	t.Cleanup(func() { _ = l.Close() })
}

func names(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		if e.Name() != ".stage.lock" {
			out = append(out, e.Name())
		}
	}
	slices.Sort(out)
	return out
}

func TestASweepRemovesOnlyTheDeadStagesOfItsKindsAndUsers(t *testing.T) {
	t.Parallel()
	dir := privateDir(t)
	remove := map[string]string{".c." + hex("a"): "unix", ".h." + hex("a"): "unixpacket"}
	for name, network := range remove {
		bound(t, network, filepath.Join(dir, name), false)
	}
	live := map[string]string{
		".c." + hex("1"): "unix", ".h." + hex("1"): "unixpacket",
		".c." + hex("2"): "unixpacket", ".h." + hex("2"): "unix",
	}
	inert := map[string]string{
		".s." + hex("3"): "unix", ".s." + hex("4"): "unixpacket",
		".c.abc": "unix", ".c." + hex("A"): "unix", ".c." + hex("b") + "0": "unix", ".x." + hex("b"): "unix",
		"ctl.sock": "unix", ".new.1": "unix", ".c." + hex("e"): "unix",
	}
	for name, network := range live {
		listening(t, network, filepath.Join(dir, name), 8)
	}
	for name, network := range inert {
		bound(t, network, filepath.Join(dir, name), false)
	}
	if err := os.WriteFile(filepath.Join(dir, ".h."+hex("6")), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	dead := filepath.Join(dir, "dead.sock")
	bound(t, "unix", dead, false)
	if err := os.Symlink(dead, filepath.Join(dir, ".c."+hex("7"))); err != nil {
		t.Fatal(err)
	}
	want := []string{".h." + hex("6"), ".c." + hex("7"), "dead.sock"}
	for _, m := range []map[string]string{live, inert} {
		for name := range m {
			want = append(want, name)
		}
	}
	slices.Sort(want)
	var l logs
	res := stage.Sweep(both(dir+"/", ".c."+hex("e")), l.opts())
	if res.Removed != 2 {
		t.Fatalf("%+v, want the two dead stages removed", res)
	}
	if got := names(t, dir); !slices.Equal(got, want) {
		t.Fatalf("names after the sweep %v, want %v", got, want)
	}
	if len(l.info) == 0 || len(l.warn) != 0 {
		t.Fatalf("info %v, warnings %v", l.info, l.warn)
	}
	bound(t, "unix", filepath.Join(dir, ".c."+hex("f")), false)
	if res := stage.Sweep(both(dir+"/"), l.opts(os.Getuid()+1)); res.Removed != 0 {
		t.Fatalf("a sweep for other users removed %d names", res.Removed)
	}
}

func accepted(t *testing.T, l *net.UnixListener) bool {
	t.Helper()
	rc, err := l.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	got := false
	var aerr error
	if err := rc.Control(func(fd uintptr) {
		nfd, _, err := unix.Accept4(int(fd), unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC)
		switch {
		case err == nil:
			got = true
			_ = unix.Close(nfd)
		case err != unix.EAGAIN && err != unix.EWOULDBLOCK:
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

func TestASweepKeepsAStageWithAFullQueueAndSendsNothingToTheLiveEndpoint(t *testing.T) {
	t.Parallel()
	dir := privateDir(t)
	full := filepath.Join(dir, ".c."+hex("1"))
	fl, err := net.ListenUnix("unix", &net.UnixAddr{Name: full, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	fl.SetUnlinkOnClose(false)
	t.Cleanup(func() { _ = fl.Close() })
	rc, err := fl.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	if err := rc.Control(func(fd uintptr) {
		if err := unix.Listen(int(fd), 0); err != nil {
			t.Fatal(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	var clients []net.Conn
	for i := 0; i < 8; i++ {
		c, err := net.Dial("unix", full)
		if err != nil {
			break
		}
		clients = append(clients, c)
	}
	t.Cleanup(func() {
		for _, c := range clients {
			_ = c.Close()
		}
	})
	liveName := ".c." + hex("2")
	live, err := net.ListenUnix("unix", &net.UnixAddr{Name: filepath.Join(dir, liveName), Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	live.SetUnlinkOnClose(false)
	t.Cleanup(func() { _ = live.Close() })
	var l logs
	res := stage.Sweep(both(dir+"/", liveName), l.opts())
	if res.Removed != 0 || res.Kept != 1 {
		t.Fatalf("%+v, want the stage with the full queue kept", res)
	}
	if accepted(t, live) {
		t.Fatal("the sweep sent a connection to the live endpoint")
	}
}

func windowStage(t *testing.T, path string, bound chan struct{}) (finish func() error) {
	t.Helper()
	proceed := make(chan struct{})
	type result struct {
		st  *stage.Stage
		err error
	}
	res := make(chan result, 1)
	go func() {
		st, err := stage.New("test socket", path, stage.Control, func(name string) (*net.UnixListener, error) {
			fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
			if err != nil {
				return nil, err
			}
			if err := unix.Bind(fd, &unix.SockaddrUnix{Name: name}); err != nil {
				_ = unix.Close(fd)
				return nil, err
			}
			close(bound)
			<-proceed
			if err := unix.Listen(fd, 8); err != nil {
				_ = unix.Close(fd)
				return nil, err
			}
			f := os.NewFile(uintptr(fd), name)
			defer f.Close()
			l, err := net.FileListener(f)
			if err != nil {
				return nil, err
			}
			return l.(*net.UnixListener), nil
		}, stage.Options{})
		res <- result{st, err}
	}()
	var once sync.Once
	var err error
	finish = func() error {
		once.Do(func() {
			close(proceed)
			r := <-res
			err = r.err
			if r.st != nil {
				t.Cleanup(r.st.Abort)
			}
		})
		return err
	}
	t.Cleanup(func() { _ = finish() })
	return finish
}

func TestASweepSkipsADirectoryWhileAStagerHasABoundNameThatDoesNotListen(t *testing.T) {
	t.Parallel()
	dir := privateDir(t)
	path := filepath.Join(dir, "ctl.sock")
	bound := make(chan struct{})
	finish := windowStage(t, path, bound)
	<-bound
	other, err := stage.New("test socket", filepath.Join(dir, "other.sock"), stage.Handoff, func(name string) (*net.UnixListener, error) {
		return net.ListenUnix("unixpacket", &net.UnixAddr{Name: name, Net: "unixpacket"})
	}, stage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(other.Abort)
	var l logs
	res := stage.Sweep(both(dir+"/"), l.opts())
	if res.Skipped != 1 || res.Removed != 0 {
		t.Fatalf("%+v, want the directory skipped", res)
	}
	if names, _ := filepath.Glob(filepath.Join(dir, ".c.*")); len(names) != 1 {
		t.Fatalf("the bound name of the stager was removed: %v", names)
	}
	if err := finish(); err != nil {
		t.Fatal(err)
	}
	if res := stage.Sweep(both(dir+"/"), l.opts()); res.Removed != 0 || res.Skipped != 0 {
		t.Fatalf("%+v, want the two live stages kept", res)
	}
}

func TestAStageWhoseNameWasSweptStillEndsAndNeverCommits(t *testing.T) {
	t.Parallel()
	dir := privateDir(t)
	path := filepath.Join(dir, "ctl.sock")
	st, err := stage.New("control socket", path, stage.Control, func(name string) (*net.UnixListener, error) {
		return net.ListenUnix("unix", &net.UnixAddr{Name: name, Net: "unix"})
	}, stage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
	var l logs
	if res := stage.Sweep(both(dir+"/"), l.opts()); res.Removed != 1 {
		t.Fatalf("%+v, want the closed stage removed", res)
	}
	if err := st.Commit(); err == nil {
		t.Fatal("a stage whose name was swept committed")
	}
	st.Abort()
	if _, err := os.Lstat(path); err == nil {
		t.Fatal("the control path exists after a commit that failed")
	}
}

func TestASweepRefusesADirectoryThatBreaksItsPolicy(t *testing.T) {
	t.Parallel()
	dir := privateDir(t)
	bound(t, "unix", filepath.Join(dir, ".c."+hex("a")), false)
	if err := os.Chmod(dir, 0o770); err != nil {
		t.Fatal(err)
	}
	var l logs
	res := stage.Sweep([]stage.Target{{Dir: dir + "/", Kind: stage.Control, Mask: 0o027}}, l.opts())
	if res.Skipped != 1 || res.Removed != 0 || len(l.warn) != 1 {
		t.Fatalf("%+v, warnings %v", res, l.warn)
	}
	res = stage.Sweep([]stage.Target{{Dir: dir + "/", Kind: stage.Control, Mask: 0o007}}, l.opts())
	if res.Removed != 1 {
		t.Fatalf("%+v, want the stage removed under a policy that allows the group", res)
	}
}

func TestASweepWorksInTheDirectoryThatTheKernelResolvesAndForAnAtSpelling(t *testing.T) {
	t.Parallel()
	base := privateDir(t)
	real := filepath.Join(base, "real", "sub")
	if err := os.MkdirAll(real, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, filepath.Join(base, "link")); err != nil {
		t.Fatal(err)
	}
	bound(t, "unix", filepath.Join(base, "real", ".c."+hex("a")), false)
	bound(t, "unix", filepath.Join(base, ".c."+hex("a")), true)
	var l logs
	if res := stage.Sweep(both(base+"/link/../"), l.opts()); res.Removed != 1 || present(filepath.Join(base, "real"), ".c."+hex("a")) || !present(base, ".c."+hex("a")) {
		t.Fatalf("%+v: the sweep did not work in the directory that the kernel resolves", res)
	}
	at, err := os.MkdirTemp(".", "@d")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(at) })
	bound(t, "unix", "./"+filepath.Join(at, ".c."+hex("a")), false)
	listening(t, "unix", "./"+filepath.Join(at, ".c."+hex("b")), 8)
	if res := stage.Sweep(both("./"+at+"/"), l.opts()); res.Removed != 1 || !present(at, ".c."+hex("b")) {
		t.Fatalf("%+v, want the stage removed in a directory whose name starts with @", res)
	}
}

func TestASweepStopsAtItsBoundsAndSaysSoOnce(t *testing.T) {
	t.Parallel()
	dir := privateDir(t)
	for i := range 70 {
		bound(t, "unix", filepath.Join(dir, fmt.Sprintf(".c.%016x", i)), false)
	}
	var l logs
	res := stage.Sweep(both(dir+"/"), l.opts())
	if res.Removed != 64 || len(l.warn) != 1 {
		t.Fatalf("%+v, warnings %v", res, l.warn)
	}
	many := privateDir(t)
	for i := range 300 {
		if err := os.WriteFile(filepath.Join(many, fmt.Sprintf("f%d", i)), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	l = logs{}
	res = stage.Sweep(both(many+"/"), l.opts())
	if res.Scanned != 256 || len(l.warn) != 1 {
		t.Fatalf("%+v, warnings %v", res, l.warn)
	}
}

func lockDir(t *testing.T, dir string, how int) *os.File {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(dir, ".stage.lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.Flock(int(f.Fd()), how); err != nil {
		t.Fatal(err)
	}
	return f
}

func newStage(dir string) (*stage.Stage, error) {
	return stage.New("test socket", filepath.Join(dir, "s.sock"), stage.Control, func(name string) (*net.UnixListener, error) {
		return net.ListenUnix("unix", &net.UnixAddr{Name: name, Net: "unix"})
	}, stage.Options{})
}

func TestAStagerWaitsForTheLockOfASweepAndFailsAfterItsBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		dir := privateDir(t)
		held := lockDir(t, dir, unix.LOCK_EX)
		got := make(chan error, 1)
		go func() {
			st, err := newStage(dir)
			if st != nil {
				defer st.Abort()
			}
			got <- err
		}()
		synctest.Wait()
		select {
		case err := <-got:
			t.Fatalf("a stager did not wait for the lock: %v", err)
		default:
		}
		_ = held.Close()
		time.Sleep(100 * time.Millisecond)
		if err := <-got; err != nil {
			t.Fatalf("a stager that the lock released: %v", err)
		}
		held = lockDir(t, dir, unix.LOCK_EX)
		defer held.Close()
		go func() {
			_, err := newStage(dir)
			got <- err
		}()
		time.Sleep(2 * time.Second)
		if err := <-got; err == nil {
			t.Fatal("a stager took a directory that a sweep held for longer than its budget")
		}
		if n := len(names(t, dir)); n != 0 {
			t.Fatalf("a failed stager left %d names", n)
		}
	})
}

func TestASweepReportsOnlyAfterItReleasesTheDirectory(t *testing.T) {
	t.Parallel()
	dir := privateDir(t)
	listening(t, "unix", filepath.Join(dir, ".c."+hex("1")), 8)
	checked := 0
	o := stage.Options{Uids: []int{os.Getuid()}, Info: func(string, ...any) {
		checked++
		f := lockDir(t, dir, unix.LOCK_SH|unix.LOCK_NB)
		_ = f.Close()
	}, Warn: func(string, ...any) {}}
	if res := stage.Sweep(both(dir+"/"), o); res.Kept != 1 || checked == 0 {
		t.Fatalf("%+v, reports %d", res, checked)
	}
}

func TestAStageStaysInTheDirectoryThatItLockedWhenAParentLinkIsRetargeted(t *testing.T) {
	t.Parallel()
	base := privateDir(t)
	a, b := filepath.Join(base, "a"), filepath.Join(base, "b")
	for _, d := range []string{a, b} {
		if err := os.Mkdir(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(a, link); err != nil {
		t.Fatal(err)
	}
	st, err := stage.New("test socket", link+"/live.sock", stage.Control, func(name string) (*net.UnixListener, error) {
		if err := os.Remove(link); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(b, link); err != nil {
			t.Fatal(err)
		}
		return net.ListenUnix("unix", &net.UnixAddr{Name: name, Net: "unix"})
	}, stage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if got := names(t, a); len(got) != 1 || len(names(t, b)) != 0 {
		t.Fatalf("staged names in the locked directory %v and in the retargeted one %v", got, names(t, b))
	}
	if err := st.Commit(); err != nil {
		t.Fatal(err)
	}
	if !present(a, "live.sock") || present(b, "live.sock") || len(names(t, a)) != 1 {
		t.Fatalf("the commit did not stay in the locked directory: %v and %v", names(t, a), names(t, b))
	}
}

func TestAStagerAndASweepRefuseAGuardLockThatIsNotAPrivateRegularFile(t *testing.T) {
	t.Parallel()
	for name, prepare := range map[string]func(dir string) error{
		"a mode that others can read": func(dir string) error {
			return os.WriteFile(filepath.Join(dir, ".stage.lock"), nil, 0o644)
		},
		"a symbolic link": func(dir string) error {
			return os.Symlink(filepath.Join(dir, "target"), filepath.Join(dir, ".stage.lock"))
		},
		"two links": func(dir string) error {
			if err := os.WriteFile(filepath.Join(dir, "other"), nil, 0o600); err != nil {
				return err
			}
			return os.Link(filepath.Join(dir, "other"), filepath.Join(dir, ".stage.lock"))
		},
	} {
		dir := privateDir(t)
		if err := prepare(dir); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(filepath.Join(dir, ".stage.lock"), 0o644); err != nil && name != "a symbolic link" {
			t.Fatal(err)
		}
		if st, err := newStage(dir); err == nil {
			st.Abort()
			t.Errorf("%s: a stager took the guard", name)
		}
		var l logs
		if res := stage.Sweep(both(dir+"/"), l.opts()); res.Skipped != 1 || len(l.warn) != 1 {
			t.Errorf("%s: %+v, warnings %v", name, res, l.warn)
		}
	}
}

func TestAStageNeedsOnlySearchPermissionAndASweepSkipsADirectoryItCannotRead(t *testing.T) {
	t.Parallel()
	if os.Getuid() == 0 {
		t.Skip("root reads every directory")
	}
	dir := privateDir(t)
	if err := os.Chmod(dir, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	st, err := newStage(dir)
	if err != nil {
		t.Fatalf("a stage in a directory that it can search and write but not read: %v", err)
	}
	st.Abort()
	var l logs
	if res := stage.Sweep(both(dir+"/"), l.opts()); res.Skipped != 1 || len(l.info) != 1 || len(l.warn) != 0 {
		t.Fatalf("%+v, info %v, warnings %v", res, l.info, l.warn)
	}
}

func TestAProcessOfAnotherUserCannotHoldTheGuardOfAStage(t *testing.T) {
	if os.Getuid() != 0 {
		t.Skip("switching the user needs root")
	}
	dir := privateDir(t)
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	first, err := newStage(dir)
	if err != nil {
		t.Fatal(err)
	}
	first.Abort()
	cmd := testcount.Command(t, "/bin/sh", "-c", `test -r "$2" && test -x "$2" || exit 3; if true < "$1" 2>/dev/null || true <> "$1" 2>/dev/null; then exit 0; else exit 7; fi`, "sh", filepath.Join(dir, ".stage.lock"), dir)
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 65534, Gid: 65534}}
	err = cmd.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 7 {
		t.Fatalf("a process of another user and the guard lock: %v, want exit 7 for a refused read and a refused read-write open of the lock in a directory that the user can read and search", err)
	}
	st, err := newStage(dir)
	if err != nil {
		t.Fatalf("a stage after another user tried the guard: %v", err)
	}
	st.Abort()
}

func TestAStagerRefusesAGuardWithoutTheOwnerBits(t *testing.T) {
	t.Parallel()
	dir := privateDir(t)
	lock := filepath.Join(dir, ".stage.lock")
	if err := os.WriteFile(lock, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(lock, 0); err != nil {
		t.Fatal(err)
	}
	if st, err := newStage(dir); err == nil {
		st.Abort()
		t.Error("a stager took a guard at mode 0000")
	}
	var l logs
	if res := stage.Sweep(both(dir+"/"), l.opts()); res.Skipped != 1 || len(l.warn) != 1 {
		t.Errorf("%+v, warnings %v", res, l.warn)
	}
	if fi, err := os.Stat(lock); err != nil || fi.Mode().Perm() != 0 {
		t.Errorf("a guard that existed was changed: %v, %v", fi, err)
	}
}

func TestAStageChecksThePolicyOnTheDirectoryItLocksAndNotOnALinkThatMoves(t *testing.T) {
	t.Parallel()
	base := privateDir(t)
	open := filepath.Join(base, "open")
	if err := os.Mkdir(open, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(open, 0o777); err != nil {
		t.Fatal(err)
	}
	listen := func(name string) (*net.UnixListener, error) {
		return net.ListenUnix("unix", &net.UnixAddr{Name: name, Net: "unix"})
	}
	if st, err := stage.New("test socket", open+"/live.sock", stage.Control, listen, stage.Options{Mask: 0o007}); err == nil {
		st.Abort()
		t.Fatal("a stage in a directory that others can write was bound")
	}
	if got := names(t, open); len(got) != 0 {
		t.Fatalf("a refused stage left %v", got)
	}
	checked := filepath.Join(base, "checked")
	if err := os.Mkdir(checked, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(checked, link); err != nil {
		t.Fatal(err)
	}
	st, err := stage.New("test socket", link+"/live.sock", stage.Control, func(name string) (*net.UnixListener, error) {
		if err := os.Remove(link); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(open, link); err != nil {
			t.Fatal(err)
		}
		return listen(name)
	}, stage.Options{Mask: 0o007})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Abort)
	if len(names(t, checked)) != 1 || len(names(t, open)) != 0 {
		t.Fatalf("the stage did not stay in the directory that was checked: %v and %v", names(t, checked), names(t, open))
	}
}

func TestAPreflightChecksTheTargetThroughTheStageAndLeavesNoProbeName(t *testing.T) {
	t.Parallel()
	dir := privateDir(t)
	st, err := newStage(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Abort)
	only := func() {
		t.Helper()
		if got := names(t, dir); len(got) != 1 {
			t.Fatalf("the directory holds %v, want only the staged name", got)
		}
	}
	if err := st.Preflight(); err != nil {
		t.Fatal(err)
	}
	only()
	listening(t, "unix", filepath.Join(dir, "s.sock"), 1)
	if err := st.Preflight(); err != nil {
		t.Fatalf("a socket as the target: %v", err)
	}
	if err := os.Remove(filepath.Join(dir, "s.sock")); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "s.sock"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := st.Preflight(); err == nil {
		t.Fatal("a directory as the target passed")
	}
	if err := os.Remove(filepath.Join(dir, "s.sock")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "s.sock"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := st.Preflight(); err == nil {
		t.Fatal("a regular file as the target passed")
	}
	st.Abort()
	if err := st.Preflight(); err == nil {
		t.Fatal("a preflight of an ended stage passed")
	}
}
