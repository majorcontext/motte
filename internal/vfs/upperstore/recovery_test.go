package upperstore_test

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

var errBoom = errors.New("boom")

// twoSnapshots leaves the disk with the snapshots of two checkpoints, as a crash before the deletion of the
// old one does. The store holds the files n and k.
func twoSnapshots(t *testing.T, point string) *upperstore.FakeDisk {
	t.Helper()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "n"}, w("n", 0, "ABCD"))
	ok(t, s.Checkpoint())
	play(t, s, w("n", 4, "E"))
	d.Hook(func(name string) {
		if name == point {
			d.Crash(upperstore.KeepAll, 0)
		}
	})
	if s.Checkpoint() == nil {
		t.Fatal("the checkpoint did not stop")
	}
	d.Restart()
	d.Hook(nil)
	return d
}

func TestASnapshotThatFailsItsCheckIsIgnored(t *testing.T) {
	t.Parallel()
	d := twoSnapshots(t, upperstore.PointBeforeOldSnapshotDelete)
	names := listing(t, d, "/u/snapshot")
	if len(names) != 2 {
		t.Fatalf("snapshots %v, want two", names)
	}
	f, err := d.Open("/u/snapshot/" + names[1])
	ok(t, err)
	size, _ := f.Size()
	b := make([]byte, size)
	_, err = f.ReadAt(b, 0)
	ok(t, err)
	at := bytes.Index(b, []byte{1, 0, 0, 0, 'n'})
	if at < 0 {
		t.Fatal("snapshot does not hold the name n")
	}
	_, err = f.WriteAt([]byte{'q'}, int64(at+4))
	ok(t, err)
	if got := content(t, openStore(t, d, "b2", 0, nil), "n"); got != "ABCDE" {
		t.Fatalf("n reads %q, want ABCDE", got)
	}
}

func TestAnUnreadableSnapshotFailsOpenAndDeletesNothing(t *testing.T) {
	t.Parallel()
	d := twoSnapshots(t, upperstore.PointBeforeOldSnapshotDelete)
	before := slices.Concat(listing(t, d, "/u/snapshot"), listing(t, d, "/u/journal"), listing(t, d, "/u/data/00"))
	d.FailOpen("/u/snapshot/", errBoom)
	if _, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: "b2"}); !errors.Is(err, errBoom) {
		t.Fatalf("Open: %v, want the read error", err)
	}
	d.FailOpen("", nil)
	if after := slices.Concat(listing(t, d, "/u/snapshot"), listing(t, d, "/u/journal"), listing(t, d, "/u/data/00")); !slices.Equal(before, after) {
		t.Fatalf("a failed Open changed %v to %v", before, after)
	}
}

func TestAJournalThatStartsAboveTheRecoveryStateFailsOpenAndDeletesNothing(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "n"}, w("n", 0, "ABCD"))
	ok(t, s.Checkpoint())
	play(t, s, w("n", 4, "E"))
	ok(t, s.Checkpoint())
	ok(t, s.Close())
	for _, n := range listing(t, d, "/u/snapshot") {
		ok(t, d.Remove("/u/snapshot/"+n))
	}
	before := slices.Concat(listing(t, d, "/u/journal"), listing(t, d, "/u/data/00"))
	if _, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: "b2"}); !errors.Is(err, upperstore.ErrCorrupt) {
		t.Fatalf("Open: %v, want ErrCorrupt", err)
	}
	if after := slices.Concat(listing(t, d, "/u/journal"), listing(t, d, "/u/data/00")); !slices.Equal(before, after) {
		t.Fatalf("a failed Open changed %v to %v", before, after)
	}
}

func TestOpenMakesTheSnapshotItAdoptsDurableBeforeItDeletesWhatItReplaces(t *testing.T) {
	t.Parallel()
	d := twoSnapshots(t, upperstore.PointAfterSnapshotRename)
	d.FailSyncDir("/u/snapshot", errBoom)
	if _, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: "b2"}); err == nil {
		t.Fatal("Open ignored the failed sync")
	}
	d.FailSyncDir("/u/snapshot", nil)
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	if got := content(t, openStore(t, d, "b3", 0, nil), "n"); got != "ABCDE" {
		t.Fatalf("n reads %q, want ABCDE", got)
	}
}

func TestOpenDeletesTheSupersededSnapshotBeforeItSweepsTheVersionFiles(t *testing.T) {
	t.Parallel()
	d := twoSnapshots(t, upperstore.PointBeforeOldSnapshotDelete)
	var seen []string
	d.Hook(func(name string) {
		if name == upperstore.PointBeforeVersionDelete && seen == nil {
			seen = listing(t, d, "/u/snapshot")
		}
	})
	openStore(t, d, "b2", 0, nil)
	if len(seen) != 1 {
		t.Fatalf("snapshots %v at the first deletion of a version file, want only the adopted one", seen)
	}
}

func TestAFailedOpenKeepsTheTemporarySnapshot(t *testing.T) {
	t.Parallel()
	d := twoSnapshots(t, upperstore.PointBeforeOldSnapshotDelete)
	tmp := "/u/snapshot/00000000000000ff.idx.tmp"
	f, err := d.Create(tmp)
	ok(t, err)
	ok(t, f.Close())
	names := listing(t, d, "/u/snapshot")
	d.FailOpen("/u/snapshot/"+names[len(names)-2], errBoom)
	if _, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: "b2"}); !errors.Is(err, errBoom) {
		t.Fatalf("Open: %v, want the read error", err)
	}
	if got := listing(t, d, "/u/snapshot"); !slices.Contains(got, "00000000000000ff.idx.tmp") {
		t.Fatalf("a failed Open deleted the temporary file: %v", got)
	}
}

// failedAttempt leaves a durable snapshot at the cutoff C and the version file that it names, as a checkpoint
// does that fails when it reads the snapshot back.
func failedAttempt(t *testing.T, d *upperstore.FakeDisk) *upperstore.Store {
	t.Helper()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "n"}, w("n", 0, "ABCDEFGH"), step{op: "flush"})
	d.FailOpen("/u/snapshot/", errBoom)
	if err := s.Checkpoint(); !errors.Is(err, errBoom) {
		t.Fatalf("the first attempt: %v, want the read error", err)
	}
	d.FailOpen("", nil)
	return s
}

func TestARetryAtTheSameCutoffNeverRewritesAFileASnapshotNames(t *testing.T) {
	t.Parallel()
	for seed := int64(0); seed < 24; seed++ {
		d := upperstore.NewFakeDisk()
		s := failedAttempt(t, d)
		d.Hook(func(name string) {
			if name == upperstore.PointBeforeVersionFsync {
				d.Crash(upperstore.RandomSubset, seed)
			}
		})
		_ = s.Checkpoint()
		d.Hook(nil)
		d.Restart()
		if got := content(t, openStore(t, d, "b2", 0, nil), "n"); got != "ABCDEFGH" {
			t.Fatalf("seed %d: n reads %q after a power loss in the retry, want ABCDEFGH", seed, got)
		}
	}
}

func TestARetryThatFindsADifferentVersionFileFailsAndLeavesIt(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := failedAttempt(t, d)
	v := "/u/data/00/" + listing(t, d, "/u/data/00")[0]
	f, err := d.Open(v)
	ok(t, err)
	_, err = f.WriteAt([]byte("X"), 0)
	ok(t, err)
	if err := s.Checkpoint(); err == nil {
		t.Fatal("the retry rewrote a file that a snapshot names")
	}
	b := make([]byte, 1)
	_, err = f.ReadAt(b, 0)
	ok(t, err)
	if b[0] != 'X' {
		t.Fatalf("the retry changed the file: %q", b)
	}
}

func TestASnapshotThatNamesATornVersionFileIsUnusable(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "n"}, w("n", 0, "ABCDEFGH"))
	ok(t, s.Checkpoint())
	ok(t, s.Close())
	f, err := d.Open("/u/data/00/" + listing(t, d, "/u/data/00")[0])
	ok(t, err)
	_, err = f.WriteAt([]byte{0}, 0)
	ok(t, err)
	if _, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: "b2"}); !errors.Is(err, upperstore.ErrCorrupt) {
		t.Fatalf("Open: %v, want ErrCorrupt", err)
	}
}
