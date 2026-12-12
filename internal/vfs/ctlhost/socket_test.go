package ctlhost

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/sockguard"
)

func TestStopRemovesTheSocketOnlyWhileItIsTheFileThatTheHostBoundAndNoSuccessorServesIt(t *testing.T) {
	t.Parallel()
	rows := map[string]struct {
		keep, successor bool
		removed         bool
	}{
		"its own file":                    {removed: true},
		"a path that a successor serves":  {keep: true},
		"a file that replaced the socket": {successor: true},
	}
	for name, r := range rows {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir, err := os.MkdirTemp("", "ch")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			h := &Host{Srv: &ctl.Server{}, Sock: filepath.Join(dir, "ctl.sock"), UID: os.Getuid(), GID: os.Getgid()}
			if err := h.Listen(); err != nil {
				t.Fatal(err)
			}
			h.Handover(r.keep)
			if r.successor {
				if err := os.Remove(h.Sock); err != nil {
					t.Fatal(err)
				}
				l, err := net.Listen("unix", h.Sock)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = l.Close() })
			}
			h.Stop()
			if _, err := os.Lstat(h.Sock); (err != nil) != r.removed {
				t.Fatalf("after Stop the socket is gone: %v, want %v", err != nil, r.removed)
			}
		})
	}
}

func TestAGuardHeldByAnotherProcessStopsTheBindBeforeAnyUnlinkAndLeavesThePathAtRemoval(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "ch")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	h := &Host{Srv: &ctl.Server{}, Sock: filepath.Join(dir, "ctl.sock"), Guard: filepath.Join(dir, "guard", "g.lock"), UID: os.Getuid(), GID: os.Getgid()}
	stale, err := net.Listen("unix", h.Sock)
	if err != nil {
		t.Fatal(err)
	}
	stale.(*net.UnixListener).SetUnlinkOnClose(false)
	_ = stale.Close()
	guard, err := sockguard.LockFile(h.Guard)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Listen(); !errors.Is(err, sockguard.ErrBusy) {
		t.Fatalf("Listen with the guard held: %v", err)
	}
	if _, err := os.Lstat(h.Sock); err != nil {
		t.Fatalf("a start that found the guard held touched the path: %v", err)
	}
	_ = guard.Close()
	if err := h.Listen(); err != nil {
		t.Fatal(err)
	}
	guard, err = sockguard.LockFile(h.Guard)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	h.Stop()
	if _, err := os.Lstat(h.Sock); err != nil {
		t.Fatalf("a removal that found the guard held took the path: %v", err)
	}
}
