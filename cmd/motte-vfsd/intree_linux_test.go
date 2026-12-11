//go:build linux && (amd64 || arm64)

package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/ctl"
)

func TestTheNodeLogMayNotLieOnTheMountOrBeASymbolicLink(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	mnt := filepath.Join(dir, "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	beside := filepath.Join(dir, "nodes.log")
	link := filepath.Join(dir, "link.log")
	if err := os.Symlink(beside, link); err != nil {
		t.Fatal(err)
	}
	viaLink := filepath.Join(dir, "viamnt")
	if err := os.Symlink(mnt, viaLink); err != nil {
		t.Fatal(err)
	}
	for name, p := range map[string]string{
		"on the mount":     filepath.Join(mnt, "nodes.log"),
		"below the mount":  filepath.Join(mnt, "a", "nodes.log"),
		"the mount":        mnt,
		"through a link":   filepath.Join(viaLink, "nodes.log"),
		"a symbolic link":  link,
		"dot dot to mount": filepath.Join(dir, "x", "..", "mnt", "nodes.log"),
	} {
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil && !os.IsExist(err) {
			continue
		}
		if err := checkNodeLog(mnt, p); !errors.Is(err, errNodeLogOnMount) {
			t.Errorf("%s: checkNodeLog = %v, want errNodeLogOnMount", name, err)
		}
	}
	if err := checkNodeLog(mnt, beside); err != nil {
		t.Errorf("a node log beside the mount: %v", err)
	}
}

func TestAStartThatFailsAbortsOnlyItsOwnStage(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "cs")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "ctl.sock")
	first, err := ctl.StageReplace(path, os.Getuid(), os.Getgid())
	if err != nil {
		t.Fatal(err)
	}
	second, err := ctl.StageReplace(path, os.Getuid(), os.Getgid())
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	dropCtl(nil, nil)
	dropCtl(first.Listener, first)
	if names, _ := filepath.Glob(filepath.Join(dir, ".s.*")); len(names) != 1 {
		t.Fatalf("staged names after the drop: %v, want only the second", names)
	}
	if err := second.Commit(); err != nil {
		t.Fatalf("the stage of the other start after a failed start: %v", err)
	}
}

func TestTheStagingLimitAppliesOnlyToATakeover(t *testing.T) {
	t.Parallel()
	long := "/" + strings.Repeat("d", 90) + "/ctl.sock"
	if err := checkCtlPath(long, false); err != nil {
		t.Fatalf("a start without takeover refused for a stage it never makes: %v", err)
	}
	if err := checkCtlPath(long, true); err == nil {
		t.Fatal("a takeover start with no room for its stage was accepted")
	}
	if err := checkCtlPath("/"+strings.Repeat("d", 108)+"/c", false); err == nil {
		t.Fatal("a live path over the socket name limit was accepted")
	}
}
