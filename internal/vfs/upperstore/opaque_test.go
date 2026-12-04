package upperstore_test

import (
	"errors"
	"io/fs"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

func TestOpaqueDirectoryIsOneGroupWithItsCreate(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	ok(t, s.Flush())
	d.CrashAt(3, upperstore.KeepAll, 0)
	_, err := s.Create(root, "d", upperstore.NewNode{Kind: upperstore.KindDir, Mode: 0o755, Opaque: true})
	if !errors.Is(err, upperstore.ErrCrashed) {
		t.Fatalf("crash after the first record: %v", err)
	}
	s = restart(t, d, upperstore.KeepAll, "b2")
	if _, err := s.Lookup(root, "d"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a crash between the create and the opaque record left the directory: %v", err)
	}
	u, err := s.Create(root, "d", upperstore.NewNode{Kind: upperstore.KindDir, Mode: 0o755, Opaque: true})
	ok(t, err)
	if a, _ := s.GetAttr(u); !a.Opaque {
		t.Fatal("the directory is not opaque")
	}
}

func TestSnapshotIsAConsistentCopyOfTheIndex(t *testing.T) {
	t.Parallel()
	s := openStore(t, upperstore.NewFakeDisk(), "b1", 0, nil)
	f, err := s.Create(root, "f", upperstore.NewNode{Kind: upperstore.KindFile, Mode: 0o644})
	ok(t, err)
	snap := s.Snapshot()
	ok(t, s.Write(f, 0, []byte("abc")))
	ok(t, s.Remove(root, "f", false))
	es := snap.Entries(root)
	if len(es) != 1 || es[0].Name != "f" || es[0].Unode != f {
		t.Fatalf("entries %+v", es)
	}
	if a, found := snap.Attr(f); !found || a.Size != 0 {
		t.Fatalf("attr %+v %v: a later write shows in the snapshot", a, found)
	}
	if _, found := snap.Attr(999); found {
		t.Fatal("unknown node found")
	}
}
