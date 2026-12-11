//go:build linux

package stage_test

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/internal/vfs/stage"
)

func runRole(role, dir string) int {
	switch role {
	case "race":
		sub := filepath.Join(dir, "u")
		if err := os.Mkdir(sub, 0o700); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return 1
		}
		syscall.Umask(0o777)
		var arrived sync.WaitGroup
		arrived.Add(2)
		stage.PauseBeforeLink(func() { arrived.Done(); arrived.Wait() })
		errs := make(chan error, 2)
		for range 2 {
			go func() {
				st, err := newStage(dir)
				if st != nil {
					st.Abort()
				}
				errs <- err
			}()
		}
		for range 2 {
			if err := <-errs; err != nil {
				fmt.Fprintln(os.Stderr, err)
				return 1
			}
		}
		stage.PauseBeforeLink(func() {})
		for i, row := range []struct {
			open       func(int) (int, error)
			wantLinked int32
		}{
			{func(int) (int, error) { return -1, unix.EACCES }, 0},
			{func(int) (int, error) { return unix.MemfdCreate("guard", unix.MFD_CLOEXEC) }, 1},
		} {
			var linked atomic.Int32
			restore := stage.ForceInode(row.open, unix.EPERM, &linked)
			forced := filepath.Join(dir, fmt.Sprint("f", i))
			if err := os.Mkdir(forced, 0o700); err != nil || os.Chmod(forced, 0o700) != nil {
				fmt.Fprintln(os.Stderr, err)
				return 1
			}
			st, err := newStage(forced)
			restore()
			if err != nil {
				fmt.Fprintln(os.Stderr, "forced failure", i, err)
				return 1
			}
			st.Abort()
			if linked.Load() != row.wantLinked {
				fmt.Fprintln(os.Stderr, "forced failure", i, "reached the link", linked.Load(), "times, want", row.wantLinked)
				return 1
			}
		}
		stage.ForceTmpfile(unix.ENOTSUP)
		stage.ForceNoReplaceUnsupported()
		st, err := newStage(sub)
		if st != nil {
			st.Abort()
			return 1
		}
		fmt.Println(err)
		return 0
	case "pause", "pause-fallback":
		syscall.Umask(0o777)
		if role == "pause-fallback" {
			stage.ForceTmpfile(unix.ENOTSUP)
		}
		stage.PauseBeforeLink(func() {
			fmt.Println("ready")
			_, _ = os.Stdin.Read(make([]byte, 1))
		})
		_, err := newStage(dir)
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	return 3
}

func child(t *testing.T, role, dir string) *exec.Cmd {
	t.Helper()
	cmd := testcount.Command(t, os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), "STAGE_TEST_ROLE="+role, "STAGE_TEST_DIR="+dir)
	return cmd
}

var tempGuard = regexp.MustCompile(`^\.stage\.lock\.[0-9a-f]{16}$`)

func guardState(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

func TestTwoStagersRacingToMakeTheGuardUnderARestrictiveUmaskShareOnePrivateGuard(t *testing.T) {
	dir := privateDir(t)
	out, err := child(t, "race", dir).CombinedOutput()
	if err != nil {
		t.Fatalf("two stagers under umask 0777: %v: %s", err, out)
	}
	var st unix.Stat_t
	if err := unix.Stat(filepath.Join(dir, ".stage.lock"), &st); err != nil {
		t.Fatal(err)
	}
	if st.Mode&0o777 != 0o600 || st.Nlink != 1 || int(st.Uid) != os.Getuid() {
		t.Fatalf("guard mode %o links %d owner %d, want a private 0600 file of this user with one link", st.Mode&0o777, st.Nlink, st.Uid)
	}
	if names := guardState(t, dir); fmt.Sprint(names) != "[.stage.lock f0 f1 u]" {
		t.Fatalf("directory holds %v, want only the guard and the directories of the later parts", names)
	}
	for _, forced := range []string{"f0", "f1"} {
		var g unix.Stat_t
		if err := unix.Stat(filepath.Join(dir, forced, ".stage.lock"), &g); err != nil || g.Mode&0o777 != 0o600 || g.Nlink != 1 {
			t.Fatalf("after a forced failure of the anonymous path in %s: guard %v mode %o links %d, want a private guard from the fallback", forced, err, g.Mode&0o777, g.Nlink)
		}
		if names := guardState(t, filepath.Join(dir, forced)); fmt.Sprint(names) != "[.stage.lock]" {
			t.Fatalf("directory %s holds %v, want only the guard", forced, names)
		}
	}
	for _, want := range []string{dir, "O_TMPFILE", "RENAME_NOREPLACE"} {
		if !strings.Contains(string(out), want) {
			t.Fatalf("a stager on a file system without both calls said %q, want it to contain %q", out, want)
		}
	}
	if names := guardState(t, filepath.Join(dir, "u")); len(names) != 0 {
		t.Fatalf("the failed stager left %v, want no guard and no temporary name", names)
	}
}

func tmpfileAvailable(t *testing.T, dir string) bool {
	t.Helper()
	d, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(d)
	fd, err := unix.Openat(d, ".", unix.O_TMPFILE|unix.O_RDWR|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return false
	}
	_ = unix.Close(fd)
	return true
}

func TestAStagerKilledBeforeItPublishesTheGuardLeavesNoGuardAndNothingThatABlocksTheNext(t *testing.T) {
	for _, role := range []string{"pause", "pause-fallback"} {
		t.Run(role, func(t *testing.T) {
			dir := privateDir(t)
			if role == "pause" && !tmpfileAvailable(t, dir) {
				t.Skip("the file system has no O_TMPFILE, so the anonymous path cannot run here")
			}
			cmd := child(t, role, dir)
			hold, err := cmd.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			defer hold.Close()
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			var reaped bool
			t.Cleanup(func() {
				if !reaped {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
				}
			})
			line, err := bufio.NewReader(out).ReadString('\n')
			if err != nil || line != "ready\n" {
				t.Fatalf("child said %q: %v", line, err)
			}
			if err := cmd.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			var exit *exec.ExitError
			err = cmd.Wait()
			reaped = true
			if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("child ended with %v, want the signal KILL", err)
			}
			names := guardState(t, dir)
			switch {
			case role == "pause" && len(names) != 0:
				t.Fatalf("after the kill the directory holds %v, want nothing", names)
			case role == "pause-fallback" && (len(names) != 1 || !tempGuard.MatchString(names[0])):
				t.Fatalf("after the kill the directory holds %v, want exactly one temporary name", names)
			}
			st, err := newStage(dir)
			if err != nil {
				t.Fatalf("stager after the kill: %v", err)
			}
			st.Abort()
			var lock unix.Stat_t
			if err := unix.Stat(filepath.Join(dir, ".stage.lock"), &lock); err != nil || lock.Mode&0o777 != 0o600 {
				t.Fatalf("guard after the next stager: %v mode %o", err, lock.Mode&0o777)
			}
			before := guardState(t, dir)
			var warned []string
			res := stage.Sweep([]stage.Target{{Dir: dir + "/", Kind: stage.Control, Live: "s.sock"}}, stage.Options{Warn: func(format string, args ...any) { warned = append(warned, fmt.Sprintf(format, args...)) }})
			if res.Skipped != 0 || len(warned) != 0 {
				t.Fatalf("a sweep of the directory skipped %d and warned %v, want neither", res.Skipped, warned)
			}
			if after := guardState(t, dir); fmt.Sprint(before) != fmt.Sprint(after) {
				t.Fatalf("a sweep changed %v to %v (%+v)", before, after, res)
			}
		})
	}
}
