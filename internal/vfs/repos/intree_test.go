//go:build linux && (amd64 || arm64)

package repos_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/vfs/repos"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
)

const dirFiles = 300

func TestAKernelMountMovesWithItsOpenFileAndDirectoryAndTheLastOwnerUnmountsIt(t *testing.T) {
	t.Parallel()
	kernelMountAllowed(t)
	leaves := map[string]string{"README": "hello"}
	for i := range dirFiles {
		leaves[fmt.Sprintf("d/%03d", i)] = "x"
	}
	h := newHarness(t, time.Minute, map[string]map[string]string{
		"acme/widgets": leaves, "acme/gadgets": {"a": "A"}})
	h.ready("acme/widgets")
	h.ready("acme/gadgets")
	target := t.TempDir()
	m, err := h.fs.MountIntree(t.Context(), target)
	if err != nil {
		t.Fatal(err)
	}
	unmount := func() error { return m.Unmount() }
	t.Cleanup(func() { _ = unmount() })
	widgets := filepath.Join(target, "acme", "widgets")
	file, err := os.Open(filepath.Join(widgets, "README"))
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.Open(filepath.Join(widgets, "d"))
	if err != nil {
		t.Fatal(err)
	}
	names, err := transporttest.ReadSomeNames(dir)
	if err != nil || len(names) == 0 || len(names) >= dirFiles {
		t.Fatalf("the first read of the directory gave %d names, %v, want a part of it", len(names), err)
	}
	for hop := range 2 {
		x, err := m.Export(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if hop == 0 {
			if err := x.Rollback(); err != nil {
				t.Fatal(err)
			}
			if x, err = m.Export(t.Context()); err != nil {
				t.Fatalf("an export after a rollback: %v", err)
			}
		}
		it := x.Item()
		f, n, err := repos.Adopt(t.Context(), h.cfg, target, it.Files[0], it.State)
		if err != nil {
			t.Fatal(err)
		}
		n.Start()
		if err := x.Done(); err != nil {
			t.Fatal(err)
		}
		h.fs, m = f, n
		buf := make([]byte, 8)
		if k, _ := file.ReadAt(buf, 0); string(buf[:k]) != "hello" {
			t.Fatalf("takeover %d: the open file reads %q", hop, buf[:k])
		}
		if b, err := os.ReadFile(filepath.Join(widgets, "d", fmt.Sprintf("%03d", hop))); err != nil || len(b) != 1 {
			t.Fatalf("takeover %d: a file read first after it = %q, %v", hop, b, err)
		}
	}
	for {
		more, err := transporttest.ReadSomeNames(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(more) == 0 {
			break
		}
		names = append(names, more...)
	}
	slices.Sort(names)
	if n := len(slices.Compact(names)); n != dirFiles || n != len(names) {
		t.Fatalf("the open directory listed %d names, %d distinct, want %d", len(names), n, dirFiles)
	}
	if b, err := os.ReadFile(filepath.Join(target, "acme", "gadgets", "a")); err != nil || string(b) != "A" {
		t.Fatalf("a repository attached after two takeovers = %q, %v", b, err)
	}
	if c := h.att.Calls("acme/widgets"); c != 1 {
		t.Fatalf("the control plane was asked %d times, want once", c)
	}
	_, _ = file.Close(), dir.Close()
	if err := m.Unmount(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(widgets); !os.IsNotExist(err) {
		t.Fatalf("after the unmount the target answers %v, want no mount", err)
	}
}
