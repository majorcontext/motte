//go:build linux && (amd64 || arm64)

package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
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

func TestAStartThatNeverStagedLeavesTheStagingSocketOfAnother(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "ctl.sock")
	if err := os.WriteFile(path+".new", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	dropCtl(nil, false, path)
	if _, err := os.Stat(path + ".new"); err != nil {
		t.Fatalf("a start that did not stage removed the staging name: %v", err)
	}
	dropCtl(nil, true, path)
	if _, err := os.Stat(path + ".new"); !os.IsNotExist(err) {
		t.Fatalf("a start that staged left the staging name: %v", err)
	}
}
