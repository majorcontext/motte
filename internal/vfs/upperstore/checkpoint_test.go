package upperstore_test

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

func ok(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func play(t *testing.T, s *upperstore.Store, steps ...step) {
	t.Helper()
	for _, st := range steps {
		ok(t, run(s, st))
	}
}

func content(t *testing.T, s *upperstore.Store, name string) string {
	t.Helper()
	e, err := s.Lookup(root, name)
	ok(t, err)
	a, err := s.GetAttr(e.Unode)
	ok(t, err)
	b, err := s.Read(e.Unode, 0, int(a.Size))
	ok(t, err)
	return string(b)
}

// once runs f the first time the disk passes the point.
func once(d *upperstore.FakeDisk, point string, f func()) {
	var done atomic.Bool
	d.Hook(func(name string) {
		if name == point && done.CompareAndSwap(false, true) {
			f()
		}
	})
}

func listing(t *testing.T, d *upperstore.FakeDisk, dir string) []string {
	t.Helper()
	es, err := d.ReadDir(dir)
	ok(t, err)
	var out []string
	for _, e := range es {
		out = append(out, e.Name)
	}
	slices.Sort(out)
	return out
}

// validSnapshots counts the snapshot files that end with the crc32c of the bytes before.
func validSnapshots(t *testing.T, d *upperstore.FakeDisk) int {
	t.Helper()
	n := 0
	for _, name := range listing(t, d, "/u/snapshot") {
		f, err := d.Open("/u/snapshot/" + name)
		ok(t, err)
		size, _ := f.Size()
		b := make([]byte, size)
		_, _ = f.ReadAt(b, 0)
		f.Close()
		if size > 4 && crc32.Checksum(b[:size-4], crc32.MakeTable(crc32.Castagnoli)) == binary.LittleEndian.Uint32(b[size-4:]) {
			n++
		}
	}
	return n
}

func segmentFile(first uint64) string { return fmt.Sprintf("%016x.log", first) }

func restart(t *testing.T, d *upperstore.FakeDisk, mode upperstore.CrashMode, boot string) *upperstore.Store {
	t.Helper()
	d.Crash(mode, 1)
	d.Restart()
	return openStore(t, d, boot, 0, nil)
}

func TestCheckpointKeepsALaterCopyUp(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "a"}, w("a", 0, "x"))
	once(d, upperstore.PointBeforeSnapshotRename, func() {
		play(t, s, step{op: "create", name: "b", origin: "o/abcd"}, w("b", 0, "Z"), step{op: "flush"}, step{op: "remove", name: "b"})
	})
	ok(t, s.Checkpoint())
	s = restart(t, d, upperstore.DropUnflushed, "b2")
	if got := content(t, s, "b"); got != "ZBCD" {
		t.Fatalf("b after the cleanup and a power loss: %q, want ZBCD", got)
	}
}

func TestCheckpointKeepsTheRecoverySnapshotWhole(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "n"}, w("n", 0, "ABCD"), step{op: "create", name: "x"}, w("x", 0, "1"))
	ok(t, s.Checkpoint())
	play(t, s, w("x", 0, "2"))
	once(d, upperstore.PointBeforeSwap, func() { play(t, s, step{op: "rename", name: "x", to: "n"}) })
	ok(t, s.Checkpoint())
	s = restart(t, d, upperstore.DropUnflushed, "b2")
	if got := content(t, s, "n"); got != "ABCD" {
		t.Fatalf("n after a power loss that dropped the rename: %q, want ABCD", got)
	}
}

func TestExtentsFromBeforeTheCutoffSurviveCleanup(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "n"}, w("n", 0, "ABCD"), w("n", 4, "EFGH"))
	oldSegment := segmentFile(1)
	ok(t, s.Checkpoint())
	if slices.Contains(listing(t, d, "/u/journal"), oldSegment) {
		t.Fatalf("segment %s is still there after the cleanup", oldSegment)
	}
	play(t, s, w("n", 1, "xy"), step{op: "trunc", name: "n", size: 6})
	for _, mode := range []upperstore.CrashMode{upperstore.KeepAll, upperstore.DropUnflushed} {
		if got := content(t, s, "n"); got != "AxyDEF" {
			t.Fatalf("n: %q, want AxyDEF", got)
		}
		ok(t, s.Flush())
		s = restart(t, d, mode, "b2")
	}
	if got := content(t, s, "n"); got != "AxyDEF" {
		t.Fatalf("n after the restarts: %q, want AxyDEF", got)
	}
}

func TestTruncateAboveTheCutoffHolds(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		point string
		ops   []step
	}{
		{"cut then write after the capture", upperstore.PointAfterCapture, []step{{op: "trunc", name: "n", size: 1}, w("n", 3, "Z")}},
		{"extend, cut, write", upperstore.PointAfterCapture, []step{{op: "trunc", name: "n", size: 8}, {op: "trunc", name: "n", size: 1}, w("n", 3, "Z")}},
		{"cut and write while the files are written", upperstore.PointBeforeVersionFsync, []step{{op: "trunc", name: "n", size: 1}, w("n", 3, "Z")}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			d := upperstore.NewFakeDisk()
			s := openStore(t, d, "b1", 0, nil)
			play(t, s, step{op: "create", name: "n"}, w("n", 0, "ABCD"))
			once(d, c.point, func() { play(t, s, c.ops...) })
			ok(t, s.Checkpoint())
			check := func(i int) {
				t.Helper()
				if got := content(t, s, "n"); got != "A\x00\x00Z" {
					t.Fatalf("step %d: %q, want A\\0\\0Z", i, got)
				}
			}
			for i, mode := range []upperstore.CrashMode{upperstore.KeepAll, upperstore.DropUnflushed, upperstore.DropUnflushed} {
				check(i)
				ok(t, s.Flush())
				s = restart(t, d, mode, fmt.Sprint("b", i))
				if i == 1 {
					play(t, s, step{op: "create", name: "y"}, w("y", 0, "1"))
					ok(t, s.Checkpoint())
				}
			}
			check(3)
		})
	}
}

func TestFloorSurvivesASecondCheckpoint(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "n", origin: "o/abcd"}, step{op: "trunc", name: "n", size: 1}, step{op: "trunc", name: "n", size: 4}, w("n", 3, "Z"))
	play(t, s, step{op: "create", name: "m", origin: "o/abcd"}, step{op: "trunc", name: "m", size: 1}, step{op: "trunc", name: "m", size: 4})
	check := func(i int) {
		t.Helper()
		for name, want := range map[string]string{"n": "A\x00\x00Z", "m": "A\x00\x00\x00"} {
			if got := content(t, s, name); got != want {
				t.Fatalf("round %d: %s reads %q, want %q", i, name, got, want)
			}
		}
	}
	check(0)
	ok(t, s.Checkpoint())
	check(1)
	s = restart(t, d, upperstore.DropUnflushed, "b2")
	check(2)
	play(t, s, step{op: "create", name: "k"}, w("k", 0, "1"))
	ok(t, s.Checkpoint())
	check(3)
	s = restart(t, d, upperstore.DropUnflushed, "b3")
	check(4)
}

func TestReplayAfterACheckpointKeepsTheNextWrite(t *testing.T) {
	t.Parallel()
	for _, mode := range []upperstore.CrashMode{upperstore.KeepAll, upperstore.DropUnflushed} {
		d := upperstore.NewFakeDisk()
		s := openStore(t, d, "b1", 0, nil)
		play(t, s, step{op: "create", name: "a"}, w("a", 0, "ABCD"), step{op: "flush"})
		c := s.Seq()
		once(d, upperstore.PointBeforeSnapshotRename, func() { play(t, s, w("a", 4, "E"), step{op: "flush"}) })
		ok(t, s.Checkpoint())
		last := s.Seq()
		s = restart(t, d, mode, "b2")
		if got := content(t, s, "a"); got != "ABCDE" {
			t.Fatalf("mode %d: a reads %q, want ABCDE", mode, got)
		}
		if s.Seq() != last+1 {
			t.Fatalf("mode %d: seq %d after the restart, want %d", mode, s.Seq(), last+1)
		}
		if got := listing(t, d, "/u/journal"); !slices.Contains(got, segmentFile(c+1)) {
			t.Fatalf("mode %d: journal %v lacks the segment that starts at %d", mode, got, c+1)
		}
	}
}

// A segment of an older store holds records on both sides of the cutoff.
// spanningDisk leaves a disk whose one segment holds records on both sides of the cutoff of its snapshot, as
// a segment of an older store does. The records below the cutoff hold 4000 bytes of padding.
func spanningDisk(t *testing.T) *upperstore.FakeDisk {
	t.Helper()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "pad"}, w("pad", 0, strings.Repeat("p", 4000)), step{op: "create", name: "a"}, w("a", 0, "ABCD"))
	c := s.Seq()
	d.Hook(func(point string) {
		switch point {
		case upperstore.PointBeforeSnapshotRename:
			play(t, s, w("a", 4, "E"), step{op: "flush"})
		case upperstore.PointBeforeOldSegmentDelete:
			d.Crash(upperstore.KeepAll, 0)
		}
	})
	if err := s.Checkpoint(); err == nil {
		t.Fatal("the checkpoint did not stop at the crash")
	}
	d.Restart()
	oldSeg, newSeg := "/u/journal/"+segmentFile(1), "/u/journal/"+segmentFile(c+1)
	if got := listing(t, d, "/u/journal"); len(got) != 2 {
		t.Fatalf("journal %v, want the old segment and the new one", got)
	}
	tail, err := d.Open(newSeg)
	ok(t, err)
	size, _ := tail.Size()
	b := make([]byte, size-16)
	_, err = tail.ReadAt(b, 16)
	ok(t, err)
	head, err := d.Open(oldSeg)
	ok(t, err)
	end, _ := head.Size()
	_, err = head.WriteAt(b, end)
	ok(t, err)
	ok(t, head.Sync())
	ok(t, d.Remove(newSeg))
	ok(t, d.SyncDir("/u/journal"))
	d.Hook(nil)
	return d
}

func TestReplaySkipsTheRecordsBelowTheCutoffOfASpanningSegment(t *testing.T) {
	t.Parallel()
	s := openStore(t, spanningDisk(t), "b2", 0, nil)
	if got := content(t, s, "a"); got != "ABCDE" {
		t.Fatalf("a reads %q, want ABCDE", got)
	}
}

func TestOneCheckpointAtATime(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		d := upperstore.NewFakeDisk()
		s := openStore(t, d, "b1", 0, nil)
		play(t, s, step{op: "create", name: "n"}, w("n", 0, "ABCD"))
		second := make(chan error, 1)
		once(d, upperstore.PointAfterCapture, func() {
			play(t, s, w("n", 3, "Z"))
			hits := len(d.Hits())
			go func() { second <- s.Checkpoint() }()
			synctest.Wait()
			if n := len(d.Hits()); n != hits {
				t.Errorf("a second checkpoint passed %d points while the first one ran", n-hits)
			}
		})
		ok(t, s.Checkpoint())
		ok(t, <-second)
		if got := content(t, s, "n"); got != "ABCZ" {
			t.Fatalf("n reads %q, want ABCZ", got)
		}
		s = restart(t, d, upperstore.DropUnflushed, "b2")
		if got := content(t, s, "n"); got != "ABCZ" {
			t.Fatalf("n after the restart: %q, want ABCZ", got)
		}
	})
}

func TestTwoCheckpointsRequestedTogetherGiveTheSameBytes(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "n"}, w("n", 0, "ABCD"), w("n", 3, "Z"))
	errs := make(chan error, 2)
	for range 2 {
		go func() { errs <- s.Checkpoint() }()
	}
	ok(t, <-errs)
	ok(t, <-errs)
	s = restart(t, d, upperstore.DropUnflushed, "b2")
	if got := content(t, s, "n"); got != "ABCZ" {
		t.Fatalf("n reads %q, want ABCZ", got)
	}
}

func TestReadInFlightAcrossACheckpoint(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "n", origin: "o/abcd"}, w("n", 1, "xy"))
	files := func() []string {
		return slices.Concat(listing(t, d, "/u/journal"), listing(t, d, "/u/data/"+listing(t, d, "/u/data")[0]))
	}
	before := files()
	e, err := s.Lookup(root, "n")
	ok(t, err)
	var during []string
	once(d, upperstore.PointReadReferenced, func() {
		ok(t, s.Checkpoint())
		during = files()
	})
	b, err := s.Read(e.Unode, 0, 4)
	ok(t, err)
	if string(b) != "AxyD" {
		t.Fatalf("read %q, want AxyD", b)
	}
	for _, f := range before {
		if !slices.Contains(during, f) {
			t.Fatalf("the checkpoint deleted %s under a reader: %v", f, during)
		}
		if slices.Contains(files(), f) {
			t.Fatalf("%s is still there after the read ended", f)
		}
	}
}

func TestCheckpointLeavesARecoverableState(t *testing.T) {
	t.Parallel()
	script := []step{
		{op: "create", name: "a", origin: "o/abcd"}, w("a", 1, "xy"), {op: "create", name: "b"}, w("b", 0, "12345"),
		{op: "checkpoint"}, w("b", 2, "zz"), step{op: "trunc", name: "a", size: 2}, {op: "flush"}, {op: "checkpoint"},
	}
	sweep{script: script, lastOnly: true, cfg: cfg{fine: true}, check: func(o outcome) {
		if o.valid == 0 {
			t.Errorf("no valid snapshot after the crash at step %d", o.crashed)
		}
	}}.run(t)
}

func TestAReaderThatOutlivesACheckpointFinishesDuringTheNextCleanup(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "a"}, step{op: "create", name: "b"}, w("a", 0, "A1"), w("b", 0, "B1"))
	ok(t, s.Checkpoint())
	play(t, s, w("a", 0, "A2"), w("b", 0, "B2"))
	b, err := s.Lookup(root, "b")
	ok(t, err)
	held, hold, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var armed atomic.Bool
	d.Hook(func(name string) {
		switch {
		case name == upperstore.PointReadReferenced:
			close(held)
			<-hold
		case name == upperstore.PointBeforeVersionDelete && armed.CompareAndSwap(true, false):
			close(hold)
			ok(t, <-done)
		}
	})
	go func() { _, err := s.Read(b.Unode, 0, 2); done <- err }()
	<-held
	ok(t, s.Checkpoint())
	play(t, s, w("a", 0, "A3"), w("b", 0, "B3"))
	armed.Store(true)
	if err := s.Checkpoint(); err != nil {
		t.Fatalf("the cleanup failed when the last reader deleted a file under it: %v", err)
	}
}

func TestAFileDeletedByTheLastReaderStaysDeletedAfterAPowerLoss(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "n", origin: "o/abcd"}, w("n", 1, "xy"), step{op: "flush"})
	n, err := s.Lookup(root, "n")
	ok(t, err)
	before := listing(t, d, "/u/data/00")
	held, hold, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	d.Hook(func(name string) {
		if name == upperstore.PointReadReferenced {
			close(held)
			<-hold
		}
	})
	go func() { _, err := s.Read(n.Unode, 0, 4); done <- err }()
	<-held
	ok(t, s.Checkpoint())
	close(hold)
	ok(t, <-done)
	d.Crash(upperstore.DropUnflushed, 0)
	d.Restart()
	if after := listing(t, d, "/u/data/00"); slices.Contains(after, before[0]) {
		t.Fatalf("%s came back after a power loss: %v", before[0], after)
	}
}

func TestAnAppendCompletesWhileACaptureEncodesTheIndex(t *testing.T) {
	t.Parallel()
	d := upperstore.NewFakeDisk()
	s := openStore(t, d, "b1", 0, nil)
	play(t, s, step{op: "create", name: "n"}, w("n", 0, "ABCD"))
	once(d, upperstore.PointBeforeEncode, func() { play(t, s, w("n", 3, "Z"), step{op: "flush"}) })
	ok(t, s.Checkpoint())
	s = restart(t, d, upperstore.DropUnflushed, "b2")
	if got := content(t, s, "n"); got != "ABCZ" {
		t.Fatalf("n reads %q, want ABCZ", got)
	}
}
