//go:build linux

package fuseoverlay

import (
	"errors"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/internal/vfs/lower"
)

type endlessServer chan struct{}

func (s endlessServer) Served() <-chan struct{} { return s }

// Catches an unmount that reports the end of a go-fuse server that still serves, that waits for it without a limit, or
// that unmounts the path again after it reported the mount as gone.
func TestTheUnmountOfAGoFuseLowerTellsAGoneMountFromAnEndedServer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv, removed, fail := make(endlessServer), 0, error(syscall.EPERM)
		l := &fuseLower{srv: srv, remove: func() error { removed++; return fail }}
		start := time.Now()
		if err := l.unmount(start.Add(lower.UnmountWait)); !errors.Is(err, syscall.EPERM) || errors.Is(err, lower.ErrServerRuns) {
			t.Fatalf("a mount that stays: %v", err)
		}
		fail = nil
		if err := l.unmount(start.Add(lower.UnmountWait)); !errors.Is(err, lower.ErrServerRuns) {
			t.Fatalf("a server that serves on: %v", err)
		}
		if d := time.Since(start); d != lower.UnmountWait+lower.UnmountDrain {
			t.Fatalf("the unmount waited %s", d)
		}
		time.AfterFunc(time.Minute, func() { close(srv) })
		l.waitEnd()
		if err := l.unmount(time.Now()); err != nil || removed != 2 {
			t.Fatalf("after the end of the server: %v, %d unmounts", err, removed)
		}
	})
}
