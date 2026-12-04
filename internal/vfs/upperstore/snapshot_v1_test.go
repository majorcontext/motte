package upperstore

import (
	"errors"
	"hash/crc32"
	"slices"
	"testing"

	"github.com/coder/quartz"
)

type noBase struct{}

func (noBase) Blob(string) (Blob, error) { return nil, errors.New("no base") }

// encodeV1 writes the snapshot layout of the first release: no ctime and no file ID.
func encodeV1(ix *index, c uint64) []byte {
	var nodes []*node
	for _, n := range ix.nodes {
		nodes = append(nodes, n)
	}
	slices.SortFunc(nodes, func(a, b *node) int { return int(a.unode) - int(b.unode) })
	e := (&enc{}).raw([]byte(snapMagicV1)).u64(c).u64(ix.next).u32(uint32(len(nodes)))
	for _, n := range nodes {
		e.u64(n.unode).u64(n.parent).u8(uint8(n.kind)).u32(n.mode).u64(uint64(n.size)).u64(uint64(n.atime)).u64(uint64(n.mtime))
		e.str(n.origin).str(n.target).bool(n.opaque).str(n.version).u64(uint64(n.versionSize)).u32(n.versionCRC).u64(uint64(n.floor))
		e.u32(0)
		var names []string
		for name := range n.entries {
			names = append(names, name)
		}
		slices.Sort(names)
		e.u32(uint32(len(names)))
		for _, name := range names {
			en := n.entries[name]
			e.str(name).u64(en.unode).u8(uint8(en.kind)).bool(en.whiteout)
		}
	}
	return e.u32(crc32.Checksum(e.b, castagnoli)).b
}

// A snapshot that the first release wrote still replays: the journal behind it is gone, so the state can only
// come from the snapshot.
func TestASnapshotOfTheFirstReleaseReplays(t *testing.T) {
	t.Parallel()
	d := NewFakeDisk()
	clk := quartz.NewMock(t)
	open := func(boot string) *Store {
		s, err := Open(Options{Disk: d, Dir: "/u", Base: noBase{}, BaseCommit: "c1", Boot: boot, Clock: clk})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	s := open("b1")
	dir, err := s.Create(RootUnode, "d", NewNode{Kind: KindDir, Mode: 0o750})
	if err != nil {
		t.Fatal(err)
	}
	f, err := s.Create(dir, "f", NewNode{Kind: KindFile, Mode: 0o640})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Write(f, 0, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := s.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	es, err := d.ReadDir("/u/snapshot")
	if err != nil || len(es) != 1 {
		t.Fatalf("snapshots %v, %v", es, err)
	}
	path := "/u/snapshot/" + es[0].Name
	b := readAll(t, d, path)
	ix, c, err := decodeSnapshot(b, func(string) (int64, error) { return 0, nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Remove(path); err != nil {
		t.Fatal(err)
	}
	g, err := d.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.WriteAt(encodeV1(ix, c), 0); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(g.Sync(), g.Close(), d.SyncDir("/u/snapshot")); err != nil {
		t.Fatal(err)
	}
	s = open("b2")
	defer s.Close()
	got, err := s.Read(f, 0, 5)
	if err != nil || string(got) != "hello" {
		t.Fatalf("file reads %q, %v after a restart from a snapshot of the first release", got, err)
	}
	if a, err := s.GetAttr(dir); err != nil || a.Mode != 0o750 {
		t.Fatalf("directory %+v, %v", a, err)
	}
	if e, err := s.Lookup(dir, "f"); err != nil || e.Unode != f {
		t.Fatalf("entry %+v, %v", e, err)
	}
}

func readAll(t *testing.T, d *FakeDisk, path string) []byte {
	t.Helper()
	f, err := d.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	n, err := f.Size()
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, n)
	if err := readFull(f, b, 0); err != nil {
		t.Fatal(err)
	}
	return b
}
