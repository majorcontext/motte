//go:build linux

package store_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/tools/testcount"
	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/store"
)

func TestTheWaitForAProcessEndsWithItsContextWhileTheProcessLives(t *testing.T) {
	t.Parallel()
	fd, err := unix.PidfdOpen(os.Getpid(), 0)
	if err != nil {
		t.Skipf("no pidfd: %v", err)
	}
	defer unix.Close(fd)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := store.WaitPidfd(ctx, fd); err == nil {
		t.Fatal("the wait for a live process returned")
	}
}

func TestThePromotionLoopReportsTheTimeoutOnceAndRetriesUntilTheProcessOwnsTheCache(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		calls, owned := 0, store.ErrNodeCacheOwned
		var got []string
		store.PromoteLoop(t.Context(), func(context.Context) error {
			calls++
			if calls < 4 {
				return owned
			}
			return nil
		}, func(outcome string, _ time.Duration, _ error) { got = append(got, outcome) })
		if calls != 4 || len(got) != 2 || got[0] != "timeout" || got[1] != "promoted" {
			t.Fatalf("calls %d, reports %v: want 4 calls and one timeout, then promoted", calls, got)
		}
	})
}

func TestTheNodeCacheIsHeldOnlyWhileAnotherProcessOwnsItAndTheProbeTakesNothing(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if held, err := store.NodeCacheHeld(dir); held || err != nil {
		t.Fatalf("a directory with no cache: held %v, error %v", held, err)
	}
	release, err := store.HoldNodeCache(dir)
	if err != nil {
		t.Fatal(err)
	}
	if held, err := store.NodeCacheHeld(dir); !held || err != nil {
		t.Fatalf("an owned cache: held %v, error %v", held, err)
	}
	release()
	if held, err := store.NodeCacheHeld(dir); held || err != nil {
		t.Fatalf("after the release: held %v, error %v", held, err)
	}
	if again, err := store.HoldNodeCache(dir); err != nil {
		t.Fatalf("the probe left the lock held: %v", err)
	} else {
		again()
	}
}

func TestTheProbeOfTheNodeCacheFailsClosedOnALinkOrAFile(t *testing.T) {
	t.Parallel()
	for name, make := range map[string]func(path string) error{
		"link": func(p string) error { return os.Symlink(t.TempDir(), p) },
		"file": func(p string) error { return os.WriteFile(p, nil, 0o600) },
	} {
		dir := t.TempDir()
		if err := make(filepath.Join(dir, "seg")); err != nil {
			t.Fatal(err)
		}
		if held, err := store.NodeCacheHeld(dir); held || err == nil {
			t.Errorf("%s: held %v, error %v", name, held, err)
		}
	}
}

func TestAProofRefusesAHandleOnAProcessThatEnded(t *testing.T) {
	t.Parallel()
	if _, err := os.ReadFile("/proc/locks"); err != nil {
		t.Skipf("no lock table, so no owner can be proved: %v", err)
	}
	dir := t.TempDir()
	release, err := store.HoldNodeCache(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	cmd := testcount.Command(t, "true")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	fd, err := unix.PidfdOpen(cmd.Process.Pid, 0)
	if err != nil {
		_ = cmd.Wait()
		t.Skipf("no pidfd: %v", err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	if p := store.ProveOwnerOf(dir, os.Getpid(), fd); p != nil {
		p.Close()
		t.Fatal("a handle on a process that ended proved the owner")
	}
}

func TestAProcessThatAnswersButHoldsNoLockIsRefusedWithTheReasonAndTheIdentityOfTheLock(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "seg"), 0o755); err != nil {
		t.Fatal(err)
	}
	proof, why := store.ProveOwnerWhy(dir, func() (int, bool) { return os.Getpid(), true })
	if proof != nil {
		proof.Close()
		t.Fatal("a process that holds no lock gave a proof")
	}
	var st unix.Stat_t
	if err := unix.Stat(filepath.Join(dir, "seg"), &st); err != nil {
		t.Fatal(err)
	}
	if want := fmt.Sprintf("show no exclusive flock of it on device %d:%d inode %d", unix.Major(st.Dev), unix.Minor(st.Dev), st.Ino); !strings.Contains(why, want) {
		t.Fatalf("the refusal says %q, want %q: the holders and the identity that the scan used", why, want)
	}
}

type fakeOpts struct {
	fds      map[string]string
	dangling []string
	blocked  bool
	self     string
	pidLine  string
	locks    string
	noFdDir  bool
}

func fakeProc(t *testing.T, o fakeOpts) (proc, cache string, pidfd int) {
	t.Helper()
	me := os.Getpid()
	cache = t.TempDir()
	seg := filepath.Join(cache, "seg")
	if err := os.Mkdir(seg, 0o755); err != nil {
		t.Fatal(err)
	}
	var st unix.Stat_t
	if err := unix.Stat(seg, &st); err != nil {
		t.Fatal(err)
	}
	id := fmt.Sprintf("%x:%x:%d", unix.Major(st.Dev), unix.Minor(st.Dev), st.Ino)
	fd, err := unix.PidfdOpen(me, 0)
	if err != nil {
		t.Skipf("no pidfd: %v", err)
	}
	pidfd = fd
	proc = t.TempDir()
	pdir := filepath.Join(proc, strconv.Itoa(me))
	for _, d := range []string{"fd", "fdinfo"} {
		if err := os.MkdirAll(filepath.Join(pdir, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if o.self == "" {
		o.self = strconv.Itoa(me)
	}
	if o.pidLine == "" {
		o.pidLine = fmt.Sprintf("Pid:\t%d", me)
	}
	if err := os.Symlink(o.self, filepath.Join(proc, "self")); err != nil {
		t.Fatal(err)
	}
	write := func(path, body string) {
		if err := os.WriteFile(path, []byte(strings.ReplaceAll(body, "ID", id)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(pdir, "fdinfo", strconv.Itoa(pidfd)), "pos:\t0\n"+o.pidLine+"\n")
	for name, body := range o.fds {
		if err := os.Symlink(seg, filepath.Join(pdir, "fd", name)); err != nil {
			t.Fatal(err)
		}
		if body != "" {
			write(filepath.Join(pdir, "fdinfo", name), body)
		}
	}
	if o.blocked {
		locked := filepath.Join(cache, "locked")
		if err := os.Mkdir(locked, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
		if err := os.Symlink(filepath.Join(locked, "x"), filepath.Join(pdir, "fd", "901")); err != nil {
			t.Fatal(err)
		}
		write(filepath.Join(pdir, "fdinfo", "901"), "pos:\t0\n")
	}
	for _, name := range o.dangling {
		if err := os.Symlink(filepath.Join(cache, "gone"), filepath.Join(pdir, "fd", name)); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(proc, "locks"), o.locks)
	if o.noFdDir {
		if err := os.RemoveAll(filepath.Join(pdir, "fd")); err != nil {
			t.Fatal(err)
		}
	}
	return proc, cache, pidfd
}

func prove(t *testing.T, proc, cache string, pidfd int) (bool, string) {
	t.Helper()
	p, why := store.ProveOwnerIn(proc, cache, os.Getpid(), pidfd)
	if p != nil {
		p.Close()
	}
	return p != nil, why
}

func lockLine(kind, mode string, pid int, id string) string {
	return fmt.Sprintf("lock:\t1: %s  ADVISORY  %s %d %s 0 EOF\n", kind, mode, pid, id)
}

func TestTheOwnerIsProvedFromItsOwnDescriptorsAndNotFromTheSystemWideTable(t *testing.T) {
	t.Parallel()
	me := os.Getpid()
	cases := []struct {
		name   string
		fdinfo string
		proved bool
	}{
		{"the descriptor holds the lock and the table skipped the row", lockLine("FLOCK", "WRITE", me, "ID"), true},
		{"the lock follows an unrelated lock line", lockLine("FLOCK", "WRITE", me, "00:01:1") + lockLine("FLOCK", "WRITE", me, "ID"), true},
		{"a read lock", lockLine("FLOCK", "READ", me, "ID"), false},
		{"a POSIX lock", lockLine("POSIX", "WRITE", me, "ID"), false},
		{"an open file description lock", lockLine("OFDLCK", "WRITE", me, "ID"), false},
		{"another inode", lockLine("FLOCK", "WRITE", me, "00:01:1"), false},
		{"a lock of another process", lockLine("FLOCK", "WRITE", me+1, "ID"), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			proc, cache, pidfd := fakeProc(t, fakeOpts{fds: map[string]string{"900": "pos:\t0\n" + c.fdinfo}})
			ok, why := prove(t, proc, cache, pidfd)
			if ok != c.proved || (!ok && !strings.Contains(why, "show no exclusive flock")) {
				t.Fatalf("proved %v with reason %q, want proved %v", ok, why, c.proved)
			}
		})
	}
}

func TestAProcfsOfAnotherPidNamespaceOrAPidfdOfAnotherProcessGivesNoProof(t *testing.T) {
	t.Parallel()
	me := os.Getpid()
	held := map[string]string{"900": lockLine("FLOCK", "WRITE", me, "ID")}
	for _, c := range []struct {
		name string
		o    fakeOpts
		why  string
	}{
		{"self is another process", fakeOpts{fds: held, self: "1"}, "procfs of another pid namespace"},
		{"the pidfd names another process", fakeOpts{fds: held, pidLine: "Pid:\t4242"}, "not " + strconv.Itoa(me)},
		{"the pidfd shows no pid", fakeOpts{fds: held, pidLine: "NSpid:\t1"}, "shows no Pid"},
		{"the process ended and the pidfd shows pid 0", fakeOpts{fds: held, pidLine: "Pid:\t0"}, "not " + strconv.Itoa(me)},
		{"the process is not visible and the pidfd shows pid -1", fakeOpts{fds: held, pidLine: "Pid:\t-1"}, "not " + strconv.Itoa(me)},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			proc, cache, pidfd := fakeProc(t, c.o)
			if ok, why := prove(t, proc, cache, pidfd); ok || !strings.Contains(why, c.why) {
				t.Fatalf("proved %v with reason %q, want a refusal that says %q", ok, why, c.why)
			}
		})
	}
}

func TestAHiddenProcessFallsBackToTheLockTableAndADescriptorThatClosedIsSkipped(t *testing.T) {
	t.Parallel()
	me := os.Getpid()
	row := fmt.Sprintf("1: FLOCK  ADVISORY  WRITE %d ID 0 EOF\n", me)
	for _, c := range []struct {
		name   string
		o      fakeOpts
		proved bool
		why    string
	}{
		{"hidden, the table lists the process", fakeOpts{noFdDir: true, locks: row}, true, ""},
		{"hidden, the table lacks the process", fakeOpts{noFdDir: true}, false, "hidden or not readable (no such file or directory), and the lock table lists the holders []"},
		{"a dangling descriptor before the lock", fakeOpts{dangling: []string{"899"}, fds: map[string]string{"900": lockLine("FLOCK", "WRITE", me, "ID")}}, true, ""},
		{"a descriptor whose fdinfo closed meanwhile", fakeOpts{fds: map[string]string{"900": ""}, locks: row}, false, "show no exclusive flock"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			proc, cache, pidfd := fakeProc(t, c.o)
			if ok, why := prove(t, proc, cache, pidfd); ok != c.proved || !strings.Contains(why, c.why) {
				t.Fatalf("proved %v with reason %q, want proved %v and %q", ok, why, c.proved, c.why)
			}
		})
	}
}

func TestADescriptorDirectoryThatTheCallerMayNotReadFallsBackToTheLockTable(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root reads every descriptor directory")
	}
	me := os.Getpid()
	row := fmt.Sprintf("1: FLOCK  ADVISORY  WRITE %d ID 0 EOF\n", me)
	for _, c := range []struct {
		locks  string
		proved bool
		why    string
	}{{row, true, ""}, {"", false, "the lock table lists the holders []"}} {
		proc, cache, pidfd := fakeProc(t, fakeOpts{locks: c.locks})
		dir := filepath.Join(proc, strconv.Itoa(me), "fd")
		if err := os.Chmod(dir, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
		if ok, why := prove(t, proc, cache, pidfd); ok != c.proved || !strings.Contains(why, c.why) {
			t.Fatalf("table %q: proved %v with reason %q, want proved %v and %q", c.locks, ok, why, c.proved, c.why)
		}
	}
}

func TestAProcessThatHoldsTheLockOfTheNodeCacheByItsOwnDescriptorIsProved(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	owner, err := store.OpenSegStore(filepath.Join(root, "seg"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Put([]store.SegBlob{store.NewSegBlob([]byte("x"))}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(owner.Abandon)
	if _, err := os.Stat("/proc/locks"); err != nil {
		t.Skipf("no lock table, so no kernel that prints lock lines in fdinfo: %v", err)
	}
	proof, why := store.ProveOwnerWhy(root, func() (int, bool) { return os.Getpid(), true })
	if proof == nil {
		t.Fatalf("a process that holds the lock of the cache by its own descriptor is not proved: %s", why)
	}
	proof.Close()
}

func TestADescriptorWhoseTargetCannotBeStattedDoesNotStopTheProof(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root stats every target")
	}
	proc, cache, pidfd := fakeProc(t, fakeOpts{blocked: true, fds: map[string]string{"900": lockLine("FLOCK", "WRITE", os.Getpid(), "ID")}})
	if ok, why := prove(t, proc, cache, pidfd); !ok {
		t.Fatalf("a descriptor of an unrelated mount that cannot be stat'ed stopped the proof: %s", why)
	}
}

func TestAProbedProcessIdThatIsNotPositiveGivesNoProof(t *testing.T) {
	t.Parallel()
	for _, pid := range []int{0, -1} {
		proc, cache, pidfd := fakeProc(t, fakeOpts{})
		if p, why := store.ProveOwnerIn(proc, cache, pid, pidfd); p != nil || !strings.Contains(why, "not positive") {
			t.Fatalf("pid %d: proof %v, reason %q", pid, p != nil, why)
		}
	}
}
