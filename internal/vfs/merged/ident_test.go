package merged_test

import (
	"testing"

	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

func (x *fx) entry(dir, name string) merged.DirEntry {
	x.t.Helper()
	es, err := x.fs.ReadDir(x.t.Context(), x.walk(dir).Handle)
	ok(x.t, err)
	for _, e := range es {
		if e.Name == name {
			return e
		}
	}
	x.t.Fatalf("no entry %q in %q", name, dir)
	return merged.DirEntry{}
}

// The kernel sees the file ID of a node. It is stable across a copy-up, a rename and a restart, it comes with
// the listing, and the two spaces (base path, unode) never meet.
func TestFileIDIsTheIdentityOfTheNode(t *testing.T) {
	t.Parallel()
	x := newFx(t, map[string]string{"a": "A", "d/x": "X", "l@": "a", "e": "E"})
	id := x.walk("a").FileID
	if id == 0 || id>>63 != 0 {
		t.Fatalf("a lower file has file ID %#x, want nonzero with the top bit clear", id)
	}
	if got := x.entry("", "a"); got.FileID != id || got.Size != 1 || got.Kind != merged.KindFile {
		t.Fatalf("the listing gives %+v, want the file ID %#x with the attributes of the lookup", got, id)
	}
	seen := map[uint64]string{}
	for _, name := range []string{"a", "d", "l", "e"} {
		fid := x.entry("", name).FileID
		if prev, dup := seen[fid]; dup {
			t.Fatalf("%s and %s share file ID %#x", prev, name, fid)
		}
		seen[fid] = name
	}
	dID, lID := x.walk("d").FileID, x.walk("l").FileID
	x.write(x.walk("a").Handle, 0, "B")
	x.create("d/y", "Y")
	ok(t, x.fs.Rename(t.Context(), merged.RootHandle, "l", merged.RootHandle, "m"))
	ok(t, x.fs.Rename(t.Context(), merged.RootHandle, "a", merged.RootHandle, "z"))
	n := x.create("n", "N")
	if n.FileID>>63 != 1 || seen[n.FileID] != "" {
		t.Fatalf("a new file has file ID %#x, want the upper space", n.FileID)
	}
	check := func(when string) {
		t.Helper()
		for _, w := range []struct {
			path string
			id   uint64
		}{{"z", id}, {"d", dID}, {"m", lID}, {"n", n.FileID}} {
			dir, name := x.parent(w.path)
			_ = dir
			if got := x.walk(w.path).FileID; got != w.id {
				t.Errorf("%s: lookup of %s gives %#x, want %#x", when, w.path, got, w.id)
			}
			parent := ""
			if i := lastSlash(w.path); i >= 0 {
				parent = w.path[:i]
			}
			if got := x.entry(parent, name).FileID; got != w.id {
				t.Errorf("%s: listing of %s gives %#x, want %#x", when, w.path, got, w.id)
			}
		}
	}
	check("after the edits")
	for _, mode := range []upperstore.CrashMode{upperstore.KeepAll, upperstore.DropUnflushed} {
		ok(t, x.fs.Sync(t.Context()))
		x.crash(mode, 1)
		check("after a restart")
		ok(t, x.fs.Checkpoint())
		x.crash(mode, 1)
		check("after a checkpoint")
	}
}

func lastSlash(p string) int {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			return i
		}
	}
	return -1
}

// A listing is a read. It makes no handle, so a kernel that never forgets enumeration-only IDs pins nothing.
func TestReadDirMakesNoHandle(t *testing.T) {
	t.Parallel()
	leaves := map[string]string{}
	for _, n := range []string{"a", "b", "c", "d/x", "d/y"} {
		leaves[n] = n
	}
	x := newFx(t, leaves)
	x.create("up", "U")
	d := x.walk("d").Handle
	before := x.fs.Handles()
	for range 3 {
		for _, h := range []merged.Handle{merged.RootHandle, d} {
			_, err := x.fs.ReadDir(t.Context(), h)
			ok(t, err)
		}
	}
	if after := x.fs.Handles(); after != before {
		t.Fatalf("the table holds %d handles after the listings, want %d", after, before)
	}
}
