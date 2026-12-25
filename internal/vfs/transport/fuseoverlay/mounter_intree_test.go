//go:build linux && (amd64 || arm64)

package fuseoverlay

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/nodeid"
)

type runningIntree struct{ fuseServer }

func (runningIntree) UnmountUnused(time.Time) error { return lower.ErrServerRuns }

// Catches a server that outlives its mount and keeps the name of its node log from the next mount of the directory, or
// takes the log of that mount away when it ends.
func TestTheNodeLogNameIsFreeWhileTheOldServerRuns(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "lower.nodes")
	old, err := nodeid.CreateFileLog(path, nodeid.Header{})
	must(t, err)
	l := &fuseLower{srv: runningIntree{}, log: path}
	if err := l.unmount(time.Now()); !errors.Is(err, lower.ErrServerRuns) {
		t.Fatal(err)
	}
	next, err := nodeid.CreateFileLog(path, nodeid.Header{})
	must(t, err)
	l.removeLog()
	must(t, old.Close())
	named, err := os.Stat(path)
	must(t, err)
	if held, err := next.File().Stat(); err != nil || !os.SameFile(named, held) {
		t.Fatalf("the name has another log than the new mount: %v", err)
	}
	must(t, next.Close())
}
