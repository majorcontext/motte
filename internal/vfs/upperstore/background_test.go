package upperstore_test

import (
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

func openSmall(t *testing.T, d *upperstore.FakeDisk) *upperstore.Store {
	t.Helper()
	return openClock(t, d, quartz.NewMock(t))
}

func openClock(t *testing.T, d *upperstore.FakeDisk, clk quartz.Clock) *upperstore.Store {
	t.Helper()
	return openLimits(t, d, clk, 20, 0)
}

func openLimits(t *testing.T, d *upperstore.FakeDisk, clk quartz.Clock, records int, bytes int64) *upperstore.Store {
	t.Helper()
	s, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: "b1",
		Clock: clk, SegmentLimit: 256, CheckpointRecords: records, CheckpointBytes: bytes})
	ok(t, err)
	return s
}

func count(hits []string, name string) int {
	n := 0
	for _, h := range hits {
		if h == name {
			n++
		}
	}
	return n
}

func TestCrossingTheRecordThresholdStartsOneCheckpoint(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		d := upperstore.NewFakeDisk()
		s := openSmall(t, d)
		play(t, s, step{op: "create", name: "n"})
		for i := range 25 {
			play(t, s, w("n", 0, string(rune('a'+i))))
		}
		synctest.Wait()
		if n := count(d.Hits(), upperstore.PointAfterCapture); n != 1 {
			t.Fatalf("%d checkpoints, want 1", n)
		}
		if got := listing(t, d, "/u/snapshot"); len(got) != 1 {
			t.Fatalf("snapshots %v, want one", got)
		}
		ok(t, s.Close())
	})
}

func TestALongOverwriteLoopDoesNotGrowTheDisk(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		d := upperstore.NewFakeDisk()
		s := openSmall(t, d)
		play(t, s, step{op: "create", name: "n"})
		for i := range 600 {
			play(t, s, w("n", 0, string(rune('a'+i%26))))
		}
		synctest.Wait()
		if got := content(t, s, "n"); got != "b" {
			t.Fatalf("n reads %q, want b", got)
		}
		if j, sn := listing(t, d, "/u/journal"), listing(t, d, "/u/snapshot"); len(j) > 8 || len(sn) != 1 {
			t.Fatalf("journal %v snapshots %v: the disk grows", j, sn)
		}
		if v := listing(t, d, "/u/data/00"); len(v) > 2 {
			t.Fatalf("version files %v: the disk grows", v)
		}
		ok(t, s.Close())
	})
}

func TestABackgroundCheckpointRetriesAfterABackoffAndHealthClears(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		d := upperstore.NewFakeDisk()
		clk := quartz.NewMock(t)
		s := openClock(t, d, clk)
		play(t, s, step{op: "create", name: "n"})
		d.FailSyncDir("/u/snapshot", errBoom)
		for i := range 25 {
			play(t, s, w("n", 0, string(rune('a'+i))))
		}
		synctest.Wait()
		if !errors.Is(s.Health(), errBoom) {
			t.Fatalf("Health %v, want the failure", s.Health())
		}
		d.FailSyncDir("/u/snapshot", nil)
		tries := count(d.Hits(), upperstore.PointAfterCapture)
		for i := range 25 {
			play(t, s, w("n", 0, string(rune('a'+i))))
		}
		synctest.Wait()
		if n := count(d.Hits(), upperstore.PointAfterCapture); n != tries {
			t.Fatalf("a checkpoint started inside the backoff: %d, want %d", n, tries)
		}
		for range 6 {
			clk.Advance(200 * time.Millisecond).MustWait(t.Context())
		}
		play(t, s, w("n", 0, "z"))
		synctest.Wait()
		if err := s.Health(); err != nil {
			t.Fatalf("Health %v after a good checkpoint", err)
		}
		if j := listing(t, d, "/u/journal"); len(j) > 8 {
			t.Fatalf("journal %v did not shrink", j)
		}
		ok(t, s.Close())
	})
}

func TestAByteTriggeredCheckpointThatFailsBeforePublicationIsRetriedByASmallAppend(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		d := upperstore.NewFakeDisk()
		clk := quartz.NewMock(t)
		s := openLimits(t, d, clk, 1<<20, 600)
		play(t, s, step{op: "create", name: "n"})
		d.FailSyncDir("/u/snapshot", errBoom)
		for i := range 20 {
			play(t, s, w("n", 0, string(rune('a'+i))))
		}
		synctest.Wait()
		if !errors.Is(s.Health(), errBoom) {
			t.Fatalf("Health %v, want the failure", s.Health())
		}
		d.FailSyncDir("/u/snapshot", nil)
		for range 6 {
			clk.Advance(200 * time.Millisecond).MustWait(t.Context())
		}
		tries := count(d.Hits(), upperstore.PointAfterCapture)
		play(t, s, w("n", 0, "z"))
		synctest.Wait()
		if n := count(d.Hits(), upperstore.PointAfterCapture); n != tries+1 || s.Health() != nil {
			t.Fatalf("%d checkpoints after the backoff, want %d; Health %v", n, tries+1, s.Health())
		}
		ok(t, s.Close())
	})
}

func TestReopeningASegmentThatSpansTheCutoffCountsOnlyTheRecordsAboveIt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		d := spanningDisk(t)
		before := count(d.Hits(), upperstore.PointAfterCapture)
		s := openLimits(t, d, quartz.NewMock(t), 1<<20, 1000)
		synctest.Wait()
		if n := count(d.Hits(), upperstore.PointAfterCapture); n != before {
			t.Fatalf("Open started %d checkpoints for a journal of %d bytes above the cutoff", n-before, 100)
		}
		ok(t, s.Close())
	})
}

func TestAnExplicitCheckpointClearsABackgroundFailure(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		d := upperstore.NewFakeDisk()
		s := openSmall(t, d)
		play(t, s, step{op: "create", name: "n"})
		d.FailSyncDir("/u/snapshot", errBoom)
		for i := range 25 {
			play(t, s, w("n", 0, string(rune('a'+i))))
		}
		synctest.Wait()
		if s.Health() == nil {
			t.Fatal("the background checkpoint did not fail")
		}
		d.FailSyncDir("/u/snapshot", nil)
		ok(t, s.Checkpoint())
		if err := s.Health(); err != nil {
			t.Fatalf("Health %v after a good checkpoint", err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close %v after a good checkpoint", err)
		}
	})
}

func TestAnExplicitNoOpCheckpointClearsAFailureOfTheCleanup(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		d := upperstore.NewFakeDisk()
		s := openSmall(t, d)
		play(t, s, step{op: "create", name: "n"})
		var armed atomic.Bool
		armed.Store(true)
		written := make(chan struct{})
		d.Hook(func(name string) {
			if name == upperstore.PointBeforeSwap && armed.CompareAndSwap(true, false) {
				<-written
				d.FailSyncDir("/u/journal", errBoom)
			}
		})
		for i := range 25 {
			play(t, s, w("n", 0, string(rune('a'+i))))
		}
		close(written)
		synctest.Wait()
		if !errors.Is(s.Health(), errBoom) {
			t.Fatalf("Health %v, want the failure of the cleanup", s.Health())
		}
		d.FailSyncDir("/u/journal", nil)
		ok(t, s.Checkpoint())
		if err := s.Health(); err != nil {
			t.Fatalf("Health %v after a good checkpoint that found nothing to do", err)
		}
		ok(t, s.Close())
	})
}

func TestAnExplicitCheckpointBehindAFailingBackgroundOneLeavesHealthClear(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		d := upperstore.NewFakeDisk()
		s := openSmall(t, d)
		play(t, s, step{op: "create", name: "n"})
		var captures atomic.Int32
		explicit := make(chan error, 1)
		d.Hook(func(name string) {
			switch name {
			case upperstore.PointAfterCapture:
				if captures.Add(1) == 1 {
					go func() { explicit <- s.Checkpoint() }()
				} else {
					d.FailOpen("", nil)
				}
			case upperstore.PointBeforeSnapshotCheck:
				if captures.Load() == 1 {
					d.FailOpen("/u/snapshot/", errBoom)
				}
			}
		})
		for i := range 25 {
			play(t, s, w("n", 0, string(rune('a'+i))))
		}
		synctest.Wait()
		ok(t, <-explicit)
		if err := s.Health(); err != nil {
			t.Fatalf("Health %v: an older failure landed after a newer success", err)
		}
		ok(t, s.Close())
	})
}
