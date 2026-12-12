//go:build linux

package hist

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAnOpenThatFailsAfterLoadingARangeLeavesNoPackDescriptorOpen(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("a directory without read permission still lists for root")
	}
	path, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	d, err := Open(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Close)
	publish(t, d, makeChain("a", 3))
	before := openUnder(t, path)
	if before == 0 {
		t.Fatal("the published range holds no pack descriptor")
	}
	if err := os.Chmod(path, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o700) })
	if _, err := Open(path, 1<<20); err == nil {
		t.Fatal("an open of a directory that cannot be listed succeeded")
	}
	if after := openUnder(t, path); after != before {
		t.Fatalf("%d descriptors of the directory before the failed open, %d after", before, after)
	}
}

// openUnder counts only the descriptors of files under dir, because other tests of the process open and close their own.
func openUnder(t *testing.T, dir string) int {
	t.Helper()
	ents, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range ents {
		if l, err := os.Readlink("/proc/self/fd/" + e.Name()); err == nil && strings.HasPrefix(l, dir+"/") {
			n++
		}
	}
	return n
}

func TestARangeWithAnInvalidPackNameAfterAValidPackLeavesNoPackDescriptorOpen(t *testing.T) {
	t.Parallel()
	path, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	d, err := Open(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Close)
	publish(t, d, makeChain("a", 3))
	before := openUnder(t, path)
	b, err := os.ReadFile(filepath.Join(path, catalogName))
	if err != nil {
		t.Fatal(err)
	}
	var c catalog
	if err := json.Unmarshal(b, &c); err != nil {
		t.Fatal(err)
	}
	c.Ranges[0].Packs = append(c.Ranges[0].Packs, "../outside")
	if b, err = json.Marshal(c); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, catalogName), b, 0o600); err != nil {
		t.Fatal(err)
	}
	d2, err := Open(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d2.Close)
	if after := openUnder(t, path); after != before {
		t.Fatalf("%d descriptors of the directory before the open of the bad range, %d after", before, after)
	}
}
