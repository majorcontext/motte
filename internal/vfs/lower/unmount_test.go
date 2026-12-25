//go:build linux

package lower

import (
	"errors"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

// Catches an unmount that reports the end of a go-fuse server that still serves, that waits for it without a limit, or
// that unmounts the path again after it reported the mount as gone.
func TestTheUnmountOfAGoFuseServerTellsAGoneMountFromAnEndedServer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		removed, fail := 0, error(syscall.EPERM)
		s := &Server{served: make(chan struct{}), detach: func() error { removed++; return fail }}
		start := time.Now()
		if err := s.UnmountUnused(start.Add(UnmountWait)); !errors.Is(err, syscall.EPERM) || errors.Is(err, ErrServerRuns) {
			t.Fatalf("a mount that stays: %v", err)
		}
		fail = nil
		if err := s.UnmountUnused(start.Add(UnmountWait)); !errors.Is(err, ErrServerRuns) {
			t.Fatalf("a server that serves on: %v", err)
		}
		if d := time.Since(start); d != UnmountWait+UnmountDrain {
			t.Fatalf("the unmount waited %s", d)
		}
		time.AfterFunc(time.Minute, func() { close(s.served) })
		s.WaitEnd()
		if err := s.UnmountUnused(time.Now().Add(time.Second)); err != nil || removed != 2 {
			t.Fatalf("after the end of the server: %v, %d unmounts", err, removed)
		}
	})
}

// Catches a lazy unmount after the mount is gone, which can take a new mount at the path away, and a mount that went
// between the two tries and counts as a failure.
func TestADetachStopsWhenTheMountIsGone(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		first, second error
		lazy          int
		want          error
	}{
		"gone at once":        {syscall.EINVAL, nil, 0, nil},
		"no such path":        {syscall.ENOENT, nil, 0, nil},
		"busy, then gone":     {syscall.EBUSY, syscall.EINVAL, 1, nil},
		"busy, then detached": {syscall.EBUSY, nil, 1, nil},
		"both refused":        {syscall.EPERM, syscall.EPERM, 1, syscall.EPERM},
	} {
		lazy := 0
		err := detach(func() error { return c.first }, func() error { lazy++; return c.second })
		if !errors.Is(err, c.want) || lazy != c.lazy {
			t.Errorf("%s: %v after %d lazy unmounts, want %v after %d", name, err, lazy, c.want, c.lazy)
		}
	}
}
