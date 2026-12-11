//go:build linux && (amd64 || arm64)

package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/stage"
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
	first, err := ctl.StageReplace(path, os.Getuid(), os.Getgid(), stage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	second, err := ctl.StageReplace(path, os.Getuid(), os.Getgid(), stage.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	dropCtl(nil, nil)
	dropCtl(first.UnixListener, first)
	if names, _ := filepath.Glob(filepath.Join(dir, ".c.*")); len(names) != 1 {
		t.Fatalf("staged names after the drop: %v, want only the second", names)
	}
	if err := second.Commit(); err != nil {
		t.Fatalf("the stage of the other start after a failed start: %v", err)
	}
}

func TestTheCtlStagingLimitAppliesOnlyToATakeover(t *testing.T) {
	t.Parallel()
	ctlPath := "/" + strings.Repeat("d", 90) + "/ctl.sock"
	short := "/run/m/handoff.sock"
	if err := checkTakeoverPaths(ctlPath, short, "", false); err != nil {
		t.Fatalf("a start without takeover refused for a stage it never makes: %v", err)
	}
	if err := checkTakeoverPaths(ctlPath, short, "", true); err == nil {
		t.Fatal("a takeover start with no room for its ctl stage was accepted")
	}
}

func TestThePathsAreCheckedBeforeAnyStartOfEveryKind(t *testing.T) {
	t.Parallel()
	leaf := func(parent string, total int) string { return parent + strings.Repeat("b", total-len(parent)) }
	for _, takeover := range []bool{false, true} {
		for name, c := range map[string]struct {
			ctl, handoff string
			ok           bool
		}{
			"handoff 107 bytes":            {"/run/m/c", leaf("/run/m/", 107), true},
			"handoff 108 bytes":            {"/run/m/c", leaf("/run/m/", 108), false},
			"ctl 107 bytes":                {leaf("/run/m/", 107), "/run/m/h", true},
			"ctl 108 bytes":                {leaf("/run/m/", 108), "/run/m/h", false},
			"handoff parent 88 with slash": {"/run/m/c", "/" + strings.Repeat("d", 86) + "/h", true},
			"handoff parent 89 with slash": {"/run/m/c", "/" + strings.Repeat("d", 87) + "/h", false},
			"handoff abstract":             {"/run/m/c", "@handoff", false},
			"ctl abstract":                 {"@ctl", "/run/m/h", false},
			"handoff dot slash at":         {"/run/m/c", "./@handoff", true},
		} {
			if err := checkTakeoverPaths(c.ctl, c.handoff, "/run/m/nodes.log", takeover); (err == nil) != c.ok {
				t.Errorf("%s, takeover %v: %v, want ok %v", name, takeover, err, c.ok)
			}
		}
	}
}

func TestTheNodeLogMayNotHaveTheFormOfAStagingName(t *testing.T) {
	t.Parallel()
	for _, takeover := range []bool{false, true} {
		if err := checkTakeoverPaths("/run/m/c", "/run/m/h", "/run/m/.h.0123456789abcdef", takeover); err == nil {
			t.Fatalf("a node log with a staging name was accepted, takeover %v", takeover)
		}
		if err := checkTakeoverPaths("/run/m/c", "/run/m/h", "/run/m/.h.0123456789abcdeF", takeover); err != nil {
			t.Fatalf("a name that is not a staging name was refused: %v", err)
		}
	}
}
