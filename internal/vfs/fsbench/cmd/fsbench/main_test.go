package main

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/fsbench"
)

// A failed cleanup must fail the run and leave no JSON report.
func TestFailedCleanupWritesNoReport(t *testing.T) {
	t.Parallel()
	dir, out := t.TempDir(), filepath.Join(t.TempDir(), "r.json")
	prepare := func(d string, sub bool) (string, func() error, error) {
		root, cleanup, err := fsbench.PrepareDir(d, sub)
		return root, func() error { return errors.Join(cleanup(), errors.New("cleanup failed")) }, err
	}
	args := []string{"-dir", dir, "-n", "5", "-runs", "1", "-workloads", "create", "-json", out}
	if err := run(args, prepare); err == nil {
		t.Error("run succeeded although cleanup failed")
	}
	if _, err := os.Stat(out); err == nil {
		t.Error("report written although cleanup failed")
	}
}
