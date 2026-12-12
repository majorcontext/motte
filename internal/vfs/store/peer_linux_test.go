//go:build linux

package store_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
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

func TestAProcessThatAnswersButHoldsNoLockIsRefusedWithTheReasonAndTheHolders(t *testing.T) {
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
	if want := fmt.Sprintf("not among the holders [] of the lock on device %d:%d inode %d", unix.Major(st.Dev), unix.Minor(st.Dev), st.Ino); !strings.Contains(why, want) {
		t.Fatalf("the refusal says %q, want %q: the holders and the identity that the scan used", why, want)
	}
}
