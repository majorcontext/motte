//go:build linux && (amd64 || arm64)

package lower

import (
	"errors"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

func endedMount(runErr error, unmount func(string, int) error) *Intree {
	done := make(chan struct{})
	close(done)
	return &Intree{mnt: "/mnt", run: &serving{done: done, err: runErr}, sysUnmount: unmount}
}

func TestUnmountRetriesABusyMountAndIgnoresAServerErrorAfterTheUnmount(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		tries := 0
		m := endedMount(errors.New("the server failed"), func(string, int) error {
			if tries++; tries < 3 {
				return syscall.EBUSY
			}
			return nil
		})
		if err := m.Unmount(); err != nil || tries != 3 {
			t.Fatalf("Unmount = %v after %d tries, want nil after 3: a busy mount retries and a server error after the unmount is not returned", err, tries)
		}
	})
}

func TestUnmountGivesUpAfterFiveBusyTries(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		tries := 0
		start := time.Now()
		m := endedMount(nil, func(string, int) error { tries++; return syscall.EBUSY })
		if err := m.Unmount(); !errors.Is(err, syscall.EBUSY) || tries != 5 {
			t.Fatalf("Unmount = %v after %d tries, want EBUSY after 5", err, tries)
		}
		if got := time.Since(start); got != 130*time.Millisecond {
			t.Fatalf("the retries took %v, want pauses of 5, 15, 35 and 75 ms and none after the last try", got)
		}
	})
}

func TestUnmountRepeatsACallThatASignalInterrupted(t *testing.T) {
	t.Parallel()
	tries := 0
	m := endedMount(nil, func(string, int) error {
		if tries++; tries == 1 {
			return syscall.EINTR
		}
		return nil
	})
	if err := m.Unmount(); err != nil || tries != 2 {
		t.Fatalf("Unmount = %v after %d calls, want nil after 2: an interrupted call is no busy mount and no failure", err, tries)
	}
}
