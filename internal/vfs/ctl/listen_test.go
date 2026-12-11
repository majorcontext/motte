//go:build linux

package ctl_test

import (
	"net"
	"os"
	"path/filepath"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/ctl"
)

func TestStageReplaceKeepsTheOldServerAndTakesTheNewConnections(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "ctl.sock")
	old, err := ctl.Listen(path, os.Getuid(), os.Getgid())
	if err != nil {
		t.Fatal(err)
	}
	old.(*net.UnixListener).SetUnlinkOnClose(false)
	next, commit, err := ctl.StageReplace(path, os.Getuid(), os.Getgid())
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	before, err := net.Dial("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer before.Close()
	if err := commit(); err != nil {
		t.Fatal(err)
	}
	after, err := net.Dial("unix", path)
	if err != nil {
		t.Fatalf("a connect after the replace: %v", err)
	}
	defer after.Close()
	for name, want := range map[string]net.Listener{"before the commit": old, "after the commit": next} {
		c, err := want.Accept()
		if err != nil {
			t.Fatalf("the listener %s got no connection: %v", name, err)
		}
		_ = c.Close()
	}
	_ = old.Close()
	if c, err := net.Dial("unix", path); err != nil {
		t.Fatalf("closing the old listener removed the new socket: %v", err)
	} else {
		_ = c.Close()
	}
}
