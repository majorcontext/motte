//go:build linux

package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"
)

func TestAMarkerNamesOnePodAndOneBootAndAnotherUIDOrBootIsIgnored(t *testing.T) {
	t.Parallel()
	dir, mine := t.TempDir(), identityOf("uid-1", "boot-1")
	if isSuperseded(dir, mine) {
		t.Fatal("a pod is superseded before a takeover")
	}
	if err := markSuperseded(dir, mine); err != nil {
		t.Fatal(err)
	}
	if !isSuperseded(dir, mine) || isSuperseded(dir, identityOf("uid-2", "boot-1")) || isSuperseded(dir, identityOf("uid-1", "boot-2")) || isSuperseded(dir, "") {
		t.Fatal("the marker must name the pod and the boot that were taken over and no other")
	}
	if err := markSuperseded(dir, identityOf("uid-2", "boot-1")); err != nil || isSuperseded(dir, mine) {
		t.Fatalf("the marker of a later takeover replaces the earlier one: %v", err)
	}
}

func TestAMarkerThatIsNoSmallRegularFileIsIgnored(t *testing.T) {
	t.Parallel()
	mine := identityOf("u", "b")
	for name, plant := range map[string]func(dir string) error{
		"symlink": func(dir string) error {
			real := filepath.Join(dir, "real")
			return errors.Join(os.WriteFile(real, []byte(mine), 0o600), os.Symlink(real, filepath.Join(dir, supersededName)))
		},
		"directory": func(dir string) error { return os.Mkdir(filepath.Join(dir, supersededName), 0o700) },
		"fifo":      func(dir string) error { return unix.Mkfifo(filepath.Join(dir, supersededName), 0o600) },
		"large": func(dir string) error {
			return os.WriteFile(filepath.Join(dir, supersededName), append([]byte(mine+" "), make([]byte, maxMarker)...), 0o600)
		},
	} {
		dir := t.TempDir()
		if err := plant(dir); err != nil {
			t.Fatal(err)
		}
		if isSuperseded(dir, mine) {
			t.Fatalf("a %s marker was believed", name)
		}
	}
}

func TestAMarkerThatCannotBeWrittenReturnsAnErrorAndARollbackRemovesOnlyItsOwn(t *testing.T) {
	t.Parallel()
	if err := markSuperseded(filepath.Join(t.TempDir(), "missing"), "x y"); err == nil {
		t.Fatal("a marker that was not written reported success")
	}
	dir := t.TempDir()
	mine := identityOf("a", "b")
	if err := markSuperseded(dir, identityOf("other", "b")); err != nil {
		t.Fatal(err)
	}
	unmarkSuperseded(dir, mine)
	if !isSuperseded(dir, identityOf("other", "b")) {
		t.Fatal("a rollback removed the marker of another pod")
	}
	if err := markSuperseded(dir, mine); err != nil {
		t.Fatal(err)
	}
	unmarkSuperseded(dir, mine)
	if _, err := os.Lstat(filepath.Join(dir, supersededName)); err == nil {
		t.Fatal("a rollback left its marker")
	}
}

func TestARestartedProcessOfASupersededPodIdlesAndOnlyWithTakeover(t *testing.T) {
	t.Parallel()
	dir, mine := t.TempDir(), identityOf("u", "b")
	if err := markSuperseded(dir, mine); err != nil {
		t.Fatal(err)
	}
	busy := func() (bool, error) { return false, nil }
	synctest.Test(t, func(t *testing.T) {
		if idle, err := idleWhileSuperseded(t.Context(), false, dir, mine, busy, time.Second); idle || err != nil {
			t.Fatalf("a start without -takeover read the marker: %v %v", idle, err)
		}
		if idle, err := idleWhileSuperseded(t.Context(), true, dir, identityOf("new", "b"), busy, time.Second); idle || err != nil {
			t.Fatalf("a new pod was blocked: %v %v", idle, err)
		}
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			idle, err := idleWhileSuperseded(ctx, true, dir, mine, busy, time.Second)
			if !idle {
				err = errors.New("the process went on")
			}
			done <- err
		}()
		time.Sleep(10 * time.Second)
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("the restarted process of the superseded pod went on: %v", err)
		default:
		}
		stop()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestAnIdleRestartWhoseNodeIsFreeRemovesTheMarkerAndEndsWithAnError(t *testing.T) {
	t.Parallel()
	dir, mine := t.TempDir(), identityOf("u", "b")
	if err := markSuperseded(dir, mine); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		polls := 0
		free := func() (bool, error) { polls++; return polls >= 3, nil }
		idle, err := idleWhileSuperseded(t.Context(), true, dir, mine, free, time.Second)
		if !idle || err == nil || polls != 3 || isSuperseded(dir, mine) {
			t.Fatalf("idle=%v err=%v polls=%d marker=%v: want an error after the third free check and no marker", idle, err, polls, isSuperseded(dir, mine))
		}
	})
}

func TestTakeoverWithoutAPodUIDIsRefused(t *testing.T) {
	t.Parallel()
	if _, err := podIdentity(""); err == nil {
		t.Fatal("a start without the pod UID was accepted")
	}
	if id, err := podIdentity("u"); err != nil || id == "" {
		t.Fatalf("%q %v", id, err)
	}
}
