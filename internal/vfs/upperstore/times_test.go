package upperstore_test

import (
	"errors"
	"io/fs"
	"testing"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

type timesFx struct {
	t   *testing.T
	d   *upperstore.FakeDisk
	clk *quartz.Mock
	s   *upperstore.Store
	n   int
}

func newTimesFx(t *testing.T) *timesFx {
	t.Helper()
	x := &timesFx{t: t, d: upperstore.NewFakeDisk(), clk: quartz.NewMock(t)}
	x.s = openStore(t, x.d, "b0", 0, x.clk)
	return x
}

func (x *timesFx) tick() int64 {
	x.t.Helper()
	if d, has := x.clk.Peek(); has {
		x.clk.Advance(d).MustWait(x.t.Context())
	}
	x.clk.Advance(time.Hour).MustWait(x.t.Context())
	return x.clk.Now().UnixNano()
}

func (x *timesFx) attr(u uint64) upperstore.Attr {
	x.t.Helper()
	a, err := x.s.GetAttr(u)
	ok(x.t, err)
	return a
}

func (x *timesFx) mk(dir uint64, name string, kind upperstore.Kind) uint64 {
	x.t.Helper()
	u, err := x.s.Create(dir, name, upperstore.NewNode{Kind: kind, Mode: 0o644})
	ok(x.t, err)
	return u
}

// reopen runs fn on the store as it is after a restart, then after a checkpoint and another restart.
func (x *timesFx) reopen(fn func()) {
	x.t.Helper()
	for _, checkpoint := range []bool{false, true} {
		if checkpoint {
			ok(x.t, x.s.Checkpoint())
		}
		ok(x.t, x.s.Close())
		x.n++
		x.s = openStore(x.t, x.d, "b"+string(rune('1'+x.n)), 0, x.clk)
		fn()
	}
}

// A create, a remove and a rename change the times of the directories that gain or lose the entry, in the
// group of the operation, and replay restores them.
func TestParentDirectoryTimesFollowTheEntryChanges(t *testing.T) {
	t.Parallel()
	x := newTimesFx(t)
	d, e := x.mk(root, "d", upperstore.KindDir), x.mk(root, "e", upperstore.KindDir)
	t1 := x.tick()
	a := x.mk(d, "a", upperstore.KindFile)
	t2 := x.tick()
	ok(t, x.s.Rename(d, "a", e, "b", false))
	t3 := x.tick()
	ok(t, x.s.Remove(e, "b", false))
	_ = a
	check := func() {
		t.Helper()
		for _, w := range []struct {
			name string
			u    uint64
			t    int64
		}{{"d", d, t2}, {"e", e, t3}} {
			if got := x.attr(w.u); got.Mtime != w.t || got.Ctime != w.t {
				t.Errorf("directory %s has mtime %d ctime %d, want %d", w.name, got.Mtime, got.Ctime, w.t)
			}
		}
	}
	_ = t1
	check()
	x.reopen(check)
}

func TestAnExplicitZeroTimeIsKept(t *testing.T) {
	t.Parallel()
	x := newTimesFx(t)
	f := x.mk(root, "f", upperstore.KindFile)
	p, err := x.s.Create(root, "p", upperstore.NewNode{Kind: upperstore.KindFile, Mode: 0o644, Origin: "o/abcd", FromBase: true})
	ok(t, err)
	if a := x.attr(p); a.MtimeSet || a.CtimeSet || a.AtimeSet {
		t.Fatalf("a promotion has recorded times %+v", a)
	}
	zero := int64(0)
	ok(t, x.s.SetAttr(f, upperstore.AttrUpdate{Mtime: &zero}))
	check := func() {
		t.Helper()
		if a := x.attr(f); a.Mtime != 0 || !a.MtimeSet || !a.CtimeSet {
			t.Errorf("an explicit zero mtime reads %d, set %v", a.Mtime, a.MtimeSet)
		}
		if a := x.attr(p); a.MtimeSet {
			t.Errorf("a promotion reads as a recorded mtime")
		}
	}
	check()
	x.reopen(check)
}

// A setattr applies the times that the caller named. A size change takes the time of the operation unless the
// caller named an mtime.
func TestSetAttrAppliesOnlyTheTimesGiven(t *testing.T) {
	t.Parallel()
	x := newTimesFx(t)
	f := x.mk(root, "f", upperstore.KindFile)
	ok(t, x.s.Write(f, 0, []byte("abc")))
	t2 := x.tick()
	size, atime := int64(1), int64(5)
	ok(t, x.s.SetAttr(f, upperstore.AttrUpdate{Size: &size, Atime: &atime}))
	if a := x.attr(f); a.Mtime != t2 || a.Atime != 5 || a.Ctime != t2 {
		t.Fatalf("size and atime: mtime %d atime %d ctime %d, want %d, 5, %d", a.Mtime, a.Atime, a.Ctime, t2, t2)
	}
	t3 := x.tick()
	other := int64(9)
	ok(t, x.s.SetAttr(f, upperstore.AttrUpdate{Atime: &other}))
	check := func() {
		t.Helper()
		if a := x.attr(f); a.Mtime != t2 || a.Atime != 9 || a.Ctime != t3 {
			t.Errorf("atime only: mtime %d atime %d ctime %d, want %d, 9, %d", a.Mtime, a.Atime, a.Ctime, t2, t3)
		}
	}
	check()
	x.reopen(check)
}

func TestAPlanNamingAMissingParentFailsCleanly(t *testing.T) {
	t.Parallel()
	x := newTimesFx(t)
	f := x.mk(root, "f", upperstore.KindFile)
	seq := x.s.Seq()
	good := upperstore.Step{Parent: root, Name: "g", New: upperstore.NewNode{Kind: upperstore.KindDir, FromBase: true}}
	for name, plan := range map[string][]upperstore.Step{
		"a missing unode":  {{Parent: 999, Name: "x", New: upperstore.NewNode{Kind: upperstore.KindDir}}},
		"a pending step":   {{Parent: upperstore.Pending(3), Name: "x", New: upperstore.NewNode{Kind: upperstore.KindDir}}},
		"after a good one": {good, {Parent: 999, Name: "x", New: upperstore.NewNode{Kind: upperstore.KindDir}}},
	} {
		err := x.s.Tx(plan).Write(f, 0, []byte("z"))
		if !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s: answered %v, want not exist", name, err)
		}
		if x.s.Seq() != seq {
			t.Fatalf("%s: the sequence moved", name)
		}
		if _, err := x.s.Lookup(root, "g"); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s: the step of the failed plan is in the index: %v", name, err)
		}
	}
}

// A plan that fails is rolled back whole: the directory that a provisional step would have touched keeps its
// times, so no attribute changes without a record.
func TestAFailedPlanLeavesTheParentTimes(t *testing.T) {
	t.Parallel()
	x := newTimesFx(t)
	x.tick()
	before, seq := x.attr(root), x.s.Seq()
	plan := []upperstore.Step{{Parent: root, Name: "n", New: upperstore.NewNode{Kind: upperstore.KindDir}}}
	if err := x.s.Tx(plan).Write(999, 0, []byte("z")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a write to a missing node answered %v", err)
	}
	if after := x.attr(root); after != before || x.s.Seq() != seq {
		t.Fatalf("root is %+v after the failed plan, was %+v", after, before)
	}
}
