//go:build linux && (amd64 || arm64)

package lower

import (
	"context"
	"errors"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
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

// Catches an unmount that waits for as long as the process that served the mount before a takeover hangs, and one that
// detaches a busy mount and leaves its server.
func TestUnmountEndsAServerWhoseConnectionAnotherNamespaceKeeps(t *testing.T) {
	t.Parallel()
	for _, busy := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			m := endedMount(fuse.ErrQuiesced, func(_ string, flags int) error {
				if busy && flags != syscall.MNT_DETACH {
					return syscall.EBUSY
				}
				return nil
			})
			run, stopped := &serving{done: make(chan struct{})}, 0
			m.run, m.fsys = run, fuse.NewDefaultRawFileSystem()
			m.quiesce = func(context.Context) (int, error) {
				stopped++
				close(run.done)
				return unix.Open("/dev/null", unix.O_RDONLY, 0)
			}
			start := time.Now()
			if err := m.UnmountUnused(start.Add(UnmountWait)); err != nil || stopped != 1 || time.Since(start) != 10*time.Second {
				t.Fatalf("UnmountUnused = %v after %v, %d servers stopped, want one after 10 s", err, time.Since(start), stopped)
			}
		})
	}
}

// Catches a server that ends under a process that reads the file system through a mount of another namespace.
func TestUnmountServesForAsLongAsAnotherNamespaceKeepsTheFileSystem(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m := endedMount(fuse.ErrQuiesced, func(string, int) error { return nil })
		run := &serving{done: make(chan struct{})}
		m.run = run
		m.quiesce = func(context.Context) (int, error) { t.Error("the server was ended"); return -1, unix.EMFILE }
		start := time.Now()
		time.AfterFunc(time.Hour, func() { close(run.done) })
		if err := m.Unmount(); err != nil || time.Since(start) != time.Hour {
			t.Fatalf("Unmount = %v after %v, want nil when the other mount went, after an hour", err, time.Since(start))
		}
	})
}

// Catches an unpublish that reports success while the server of the mount serves on, and a retry that stops at the mount
// that is gone. The lowers of one volume share the wait.
func TestUnmountFailsUntilTheServerEndedAndSharesTheWait(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start, unmounts := time.Now(), 0
		by := start.Add(UnmountWait)
		for range 30 {
			m := endedMount(fuse.ErrQuiesced, func(string, int) error { unmounts++; return nil })
			run, broken := &serving{done: make(chan struct{})}, true
			m.run, m.fsys = run, fuse.NewDefaultRawFileSystem()
			m.quiesce = func(context.Context) (int, error) {
				if broken {
					return -1, unix.EMFILE
				}
				close(run.done)
				return unix.Open("/dev/null", unix.O_RDONLY, 0)
			}
			if err := m.UnmountUnused(by); !errors.Is(err, unix.EMFILE) || !errors.Is(err, ErrServerRuns) {
				t.Fatalf("UnmountUnused = %v while the server serves on", err)
			}
			broken = false
			if err := m.UnmountUnused(by); err != nil {
				t.Fatalf("the retry failed: %v", err)
			}
			if err := m.UnmountUnused(by); err != nil {
				t.Fatalf("an unmount after the end failed: %v", err)
			}
		}
		if took := time.Since(start); unmounts != 30 || took > 15*time.Second {
			t.Fatalf("%d unmounts in %v, want 30 within 15 s", unmounts, took)
		}
	})
}

// Catches a wait for each mount after the shared one is over.
func TestThirtyOneMountsThatEndTogetherWaitOnce(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		by := start.Add(UnmountWait)
		for range 31 {
			m := endedMount(fuse.ErrQuiesced, func(string, int) error { return nil })
			run := &serving{done: make(chan struct{})}
			m.run, m.fsys = run, fuse.NewDefaultRawFileSystem()
			m.quiesce = func(context.Context) (int, error) {
				close(run.done)
				return unix.Open("/dev/null", unix.O_RDONLY, 0)
			}
			if err := m.UnmountUnused(by); err != nil {
				t.Fatal(err)
			}
		}
		if took := time.Since(start); took != 10*time.Second {
			t.Fatalf("31 mounts took %v, want 10 s", took)
		}
	})
}
