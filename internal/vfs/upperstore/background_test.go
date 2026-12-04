package upperstore_test

import (
	"testing"
	"testing/synctest"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

func openSmall(t *testing.T, d *upperstore.FakeDisk) *upperstore.Store {
	t.Helper()
	s, err := upperstore.Open(upperstore.Options{Disk: d, Dir: "/u", Base: testBase, BaseCommit: "c1", Boot: "b1",
		Clock: quartz.NewMock(t), SegmentLimit: 256, CheckpointRecords: 20})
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
