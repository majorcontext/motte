package upperdir

import (
	"fmt"
	"testing"
	"time"
)

// TestRelativeGivesUpAcrossSkipListsAndOverTheCap catches a list that drops the files under a path that
// the second walk skips, and a walk of a huge upper directory that keeps a stamp for each entry.
func TestRelativeGivesUpAcrossSkipListsAndOverTheCap(t *testing.T) {
	t.Parallel()
	now := func() time.Time { return time.Unix(1000, 0) }
	u := upper("d x", "f x/1", "f y")
	first, _, err := ScanStableWalk(t.Context(), u, "", newBase(), now, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	prev := NewState(first)
	skipped, _, err := ScanStableWalk(t.Context(), u, "", newBase(), now, NewSkip([]string{"x"}), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := Relative(t.Context(), prev, skipped, newBase(), newBase("x/1", "y")); err != nil || ok {
		t.Errorf("another skip list: ok %v, %v", ok, err)
	}
	if _, ok, err := Relative(t.Context(), prev, first, newBase(), newBase("x/1", "y")); err != nil || !ok {
		t.Errorf("the same walk: ok %v, %v", ok, err)
	}
	big := NewMemFS()
	for i := range MaxStateEntries + 1 {
		big.Put(fmt.Sprint("f", i), MemNode{Mode: 0o644})
	}
	w, _, err := ScanStableWalk(t.Context(), big, "", newBase(), now, nil, nil)
	if err != nil || w.Stamps != nil || NewState(w) != nil {
		t.Errorf("%d entries: stamps %d, %v", MaxStateEntries+1, len(w.Stamps), err)
	}
}

func stampTree(u *MemFS, tick int64, paths ...string) {
	for _, p := range paths {
		n, _ := u.Get(p)
		tick++
		n.Ctime, n.Ino = tick, uint64(tick)
		u.Put(p, n)
	}
}

// TestRelativeKeepsTheChildrenOfAnOpaqueDirectoryAndRefusesToUnhideTheBase catches a list that clears a
// subtree and omits the entries that stay in it, and one that loses the base files that show again when an
// opaque directory turns into a merging one.
func TestRelativeKeepsTheChildrenOfAnOpaqueDirectoryAndRefusesToUnhideTheBase(t *testing.T) {
	t.Parallel()
	now := func() time.Time { return time.Unix(1000, 0) }
	base := newBase("d/x", "d/y")
	tracked := newBase("d/keep")
	u := upper("o d", "f d/keep")
	stampTree(u, 0, "d", "d/keep")
	first, _, _ := ScanStableWalk(t.Context(), u, "", base, now, nil, nil)
	prev := NewState(first)
	u.Put("d/add", MemNode{Mode: 0o644, Ctime: 10, Ino: 10})
	stampTree(u, 20, "d")
	w, _, _ := ScanStableWalk(t.Context(), u, "", base, now, nil, nil)
	got, ok, err := Relative(t.Context(), prev, w, base, tracked)
	if err != nil || !ok || len(got) != 3 || got[0].Path != "d" || got[1].Path != "d/add" || got[2].Path != "d/keep" {
		t.Errorf("a child added to an opaque directory: %+v %v %v", got, ok, err)
	}
	u = upper("o d")
	stampTree(u, 0, "d")
	first, _, _ = ScanStableWalk(t.Context(), u, "", base, now, nil, nil)
	prev = NewState(first)
	u.Put("d", MemNode{Mode: 0o755 | 1<<31, Ctime: 30, Ino: 30})
	w, _, _ = ScanStableWalk(t.Context(), u, "", base, now, nil, nil)
	if got, ok, err := Relative(t.Context(), prev, w, base, newBase()); err != nil || ok {
		t.Errorf("an opaque directory that merges the base again: %+v %v %v", got, ok, err)
	}
}
