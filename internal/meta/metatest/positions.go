package metatest

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"go.majorcontext.com/motte/meta"
)

var positionCases = []struct {
	name string
	fn   func(*testing.T, meta.Store)
}{
	{"a land unit on a fresh ref numbers from the root and a later unit continues from the top", positionsLandFresh},
	{"a unit whose top is not After moves the ref and assigns nothing", positionsWrongTop},
	{"the merge writes number in their own unit and one racer of many wins", positionsMergeWrites},
	{"a staged batch is invisible until the unit that moves the ref copies and clears it", positionsStaged},
	{"a staged unit with another count or pruned rows assigns nothing", positionsStagedLost},
	{"append and clear need the lease and the top", positionsAppendClear},
	{"a created ref keeps its branch record once", positionsBranch},
	{"deleting a ref and purging a repo remove the positions", positionsDeleteAndPurge},
}

func sha(i int) string { return fmt.Sprintf("%040x", i+0x100) }

func shas(from, to int) []string {
	var out []string
	for i := from; i <= to; i++ {
		out = append(out, sha(i))
	}
	return out
}

func landNumbered(s meta.Store, ref, old, new string, num meta.Numbering) (meta.Ref, error) {
	return s.LandRef(ctx, meta.LandMove{Repo: repoText, Ref: ref, Old: old, New: new, Kind: meta.WriterMerge, Num: num}, "o1", t0)
}

func positionOf(t *testing.T, s meta.Store, ref, sha string) int64 {
	t.Helper()
	n, err := s.PositionOf(ctx, repoText, ref, sha)
	if err != nil {
		return 0
	}
	return n
}

func top(t *testing.T, s meta.Store, ref string) meta.Top {
	t.Helper()
	tp, err := s.PositionTop(ctx, repoText, ref)
	ok(t, err)
	return tp
}

func lastEventPosition(t *testing.T, s meta.Store, ref string) int64 {
	t.Helper()
	evs := refEvents(t, s, repoText, ref)
	return evs[len(evs)-1].Position
}

func positionsLandFresh(t *testing.T, s meta.Store) {
	seedLandRef(t, s)
	lead(t, s, "o1")
	a, s1, s2, s3 := commitA, sha(1), sha(2), sha(3)
	ref, err := landNumbered(s, landRef, a, s2, meta.Numbering{Shas: []string{a, s1, s2}})
	ok(t, err)
	if ref.Position != 3 || top(t, s, landRef) != (meta.Top{N: 3, Sha: s2}) || lastEventPosition(t, s, landRef) != 3 {
		t.Fatalf("after the first land: ref %+v, top %+v, event position %d, want position 3 at %s", ref, top(t, s, landRef), lastEventPosition(t, s, landRef), s2)
	}
	for n, want := range map[int64]string{1: a, 2: s1, 3: s2} {
		if got, err := s.CommitAt(ctx, repoText, landRef, n); err != nil || got != want {
			t.Errorf("CommitAt(%d) = %q, %v, want %s", n, got, err, want)
		}
	}
	ref, err = landNumbered(s, landRef, s2, s3, meta.Numbering{After: s2, Shas: []string{s3}})
	ok(t, err)
	if ref.Position != 4 || positionOf(t, s, landRef, s3) != 4 || lastEventPosition(t, s, landRef) != 4 {
		t.Errorf("after the second land: ref %+v, want position 4", ref)
	}
	if _, err := s.CommitAt(ctx, repoText, landRef, 5); err == nil {
		t.Error("CommitAt(5) found a commit above the top")
	}
	if _, err := s.CommitAt(ctx, repoText, "other", 1); err == nil {
		t.Error("another ref has the positions of main")
	}
}

func positionsWrongTop(t *testing.T, s meta.Store) {
	seedLandRef(t, s)
	lead(t, s, "o1")
	s1, s2 := sha(1), sha(2)
	_, err := landNumbered(s, landRef, commitA, s1, meta.Numbering{Shas: []string{commitA, s1}})
	ok(t, err)
	ref, err := landNumbered(s, landRef, s1, s2, meta.Numbering{After: commitC, Shas: []string{s2}})
	ok(t, err)
	if ref.Commit != s2 || ref.Position != 0 || top(t, s, landRef) != (meta.Top{N: 2, Sha: s1}) || lastEventPosition(t, s, landRef) != 0 {
		t.Errorf("a wrong top: ref %+v, top %+v, want the ref moved with no position", ref, top(t, s, landRef))
	}
	ref, err = landNumbered(s, landRef, s2, sha(3), meta.Numbering{After: "", Shas: []string{sha(3)}})
	ok(t, err)
	if ref.Position != 0 || top(t, s, landRef).N != 2 {
		t.Errorf("an empty After on a ref with rows: ref %+v, top %+v, want no rows", ref, top(t, s, landRef))
	}
}

func positionsMergeWrites(t *testing.T, s meta.Store) {
	seed, err := s.MergeRef(ctx, repoText, "main", 0, commitA)
	ok(t, err)
	s1, s2 := sha(1), sha(2)
	ref, err := s.UpdateRefNumbered(ctx, repoText, "main", commitA, s1, meta.WriterMerge, meta.Numbering{Shas: []string{commitA, s1}}, nil)
	ok(t, err)
	if ref.Position != 2 || lastEventPosition(t, s, "main") != 2 {
		t.Fatalf("UpdateRefNumbered = %+v, want position 2", ref)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var won []meta.Ref
	for i := range racers {
		wg.Go(func() {
			next := sha(10 + i)
			r, err := s.MergeRefNumbered(ctx, repoText, "main", ref.Generation, next, meta.WriterMerge, meta.Numbering{After: s1, Shas: []string{next}}, nil)
			if err == nil {
				mu.Lock()
				won = append(won, r)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(won) != 1 || won[0].Position != 3 || top(t, s, "main") != (meta.Top{N: 3, Sha: won[0].Commit}) {
		t.Errorf("racers: won %+v, top %+v, want one winner at position 3", won, top(t, s, "main"))
	}
	if n, _ := s.PositionBranch(ctx, repoText, "main"); n != (meta.Branch{}) {
		t.Errorf("branch of main = %+v", n)
	}
	_ = s2
	_ = seed
}

func stagePages(t *testing.T, s meta.Store, stage string, list []string, at time.Time) {
	t.Helper()
	for i := 0; i < len(list); i += 2 {
		ok(t, s.StagePositions(ctx, repoText, landRef, stage, int64(i+1), list[i:min(i+2, len(list))], at))
	}
}

func positionsStaged(t *testing.T, s meta.Store) {
	seedLandRef(t, s)
	lead(t, s, "o1")
	list := append([]string{commitA}, shas(1, 4)...)
	stagePages(t, s, "st1", list, t0)
	stagePages(t, s, "st1", list, t0)
	if got := top(t, s, landRef); got.N != 0 {
		t.Fatalf("a staged batch is visible: top %+v", got)
	}
	if _, err := s.CommitAt(ctx, repoText, landRef, 1); err == nil {
		t.Fatal("a staged row is visible to CommitAt")
	}
	ref, err := landNumbered(s, landRef, commitA, sha(4), meta.Numbering{Stage: "st1", Count: 5})
	ok(t, err)
	if ref.Position != 5 || top(t, s, landRef) != (meta.Top{N: 5, Sha: sha(4)}) || lastEventPosition(t, s, landRef) != 5 {
		t.Fatalf("staged unit: ref %+v, top %+v, want position 5", ref, top(t, s, landRef))
	}
	if n := positionOf(t, s, landRef, sha(2)); n != 3 {
		t.Errorf("position of the third staged commit = %d, want 3", n)
	}
	ref, err = landNumbered(s, landRef, sha(4), sha(5), meta.Numbering{After: sha(4), Stage: "st1", Count: 5})
	ok(t, err)
	if ref.Position != 0 || top(t, s, landRef).N != 5 {
		t.Errorf("the staged rows were cleared by the first unit, but the second copied: %+v, top %+v", ref, top(t, s, landRef))
	}
}

func positionsStagedLost(t *testing.T, s meta.Store) {
	seedLandRef(t, s)
	lead(t, s, "o1")
	list := []string{commitA, sha(1), sha(2)}
	stagePages(t, s, "st1", list, t0)
	ref, err := landNumbered(s, landRef, commitA, sha(1), meta.Numbering{Stage: "st1", Count: 9})
	ok(t, err)
	if ref.Commit != sha(1) || ref.Position != 0 || top(t, s, landRef).N != 0 {
		t.Fatalf("a count that differs: ref %+v, top %+v, want the ref moved and no row", ref, top(t, s, landRef))
	}
	ref, err = landNumbered(s, landRef, sha(1), sha(2), meta.Numbering{Stage: "st1", Count: 3})
	ok(t, err)
	if ref.Position != 3 {
		t.Fatalf("the staged rows did not survive a unit that did not apply: %+v", ref)
	}
	stagePages(t, s, "old", []string{commitA, sha(1)}, t0.Add(-48*time.Hour))
	ok(t, s.PruneStagedPositions(ctx, t0.Add(-24*time.Hour)))
	ref, err = landNumbered(s, landRef, sha(2), sha(3), meta.Numbering{After: sha(2), Stage: "old", Count: 2})
	ok(t, err)
	if ref.Position != 0 {
		t.Errorf("a pruned stage still copied: %+v", ref)
	}
}

func positionsAppendClear(t *testing.T, s meta.Store) {
	seedLandRef(t, s)
	_, err := s.AppendPositions(ctx, repoText, landRef, "o1", t0, "", []string{commitA})
	is(t, err, meta.ErrLeaseHeld)
	lead(t, s, "o1")
	for _, c := range []struct {
		owner, after string
		list         []string
		want         bool
	}{
		{"o1", "", []string{commitA, sha(1)}, true},
		{"o1", "", []string{sha(2)}, false},
		{"o1", commitC, []string{sha(2)}, false},
		{"o1", sha(1), []string{sha(2), sha(3)}, true},
	} {
		got, err := s.AppendPositions(ctx, repoText, landRef, c.owner, t0, c.after, c.list)
		if err != nil || got != c.want {
			t.Fatalf("append after %q = %v, %v, want %v", c.after, got, err, c.want)
		}
	}
	if got := top(t, s, landRef); got != (meta.Top{N: 4, Sha: sha(3)}) {
		t.Errorf("top = %+v, want 4 at %s", got, sha(3))
	}
	_, err = s.AppendPositions(ctx, repoText, landRef, "o2", t0, sha(3), []string{sha(4)})
	is(t, err, meta.ErrLeaseHeld)
	_, err = s.ClearPositions(ctx, repoText, landRef, "o2", t0, commitA, sha(3))
	is(t, err, meta.ErrLeaseHeld)
	tip := commitA
	for _, c := range []struct{ tip, top string }{{commitC, sha(3)}, {tip, sha(2)}} {
		cleared, err := s.ClearPositions(ctx, repoText, landRef, "o1", t0, c.tip, c.top)
		if err != nil || cleared || top(t, s, landRef).N != 4 {
			t.Fatalf("clear at tip %s top %s = %v, %v, want the rows kept", c.tip, c.top, cleared, err)
		}
	}
	cleared, err := s.ClearPositions(ctx, repoText, landRef, "o1", t0, tip, sha(3))
	if err != nil || !cleared {
		t.Fatalf("clear = %v, %v", cleared, err)
	}
	if got := top(t, s, landRef); got.N != 0 {
		t.Errorf("top after clear = %+v", got)
	}
}

func positionsBranch(t *testing.T, s meta.Store) {
	br := &meta.Branch{Ref: "main", N: 7}
	if _, err := s.PositionBranch(ctx, repoText, "release"); err == nil {
		t.Fatal("a branch record exists before the creation")
	}
	_, err := s.MergeRefNumbered(ctx, repoText, "release", 0, commitA, meta.WriterMerge, meta.Numbering{Branch: br}, nil)
	ok(t, err)
	got, err := s.PositionBranch(ctx, repoText, "release")
	if err != nil || got != *br {
		t.Fatalf("branch = %+v, %v, want %+v", got, err, *br)
	}
	_, err = s.UpdateRefNumbered(ctx, repoText, "r2", "", commitA, meta.WriterMerge, meta.Numbering{Branch: br}, nil)
	ok(t, err)
	if got, err := s.PositionBranch(ctx, repoText, "r2"); err != nil || got != *br {
		t.Errorf("branch of an update-created ref = %+v, %v", got, err)
	}
	_, err = s.MergeRefNumbered(ctx, repoText, "r3", 0, commitA, meta.WriterMerge, meta.Numbering{}, nil)
	ok(t, err)
	if _, err := s.PositionBranch(ctx, repoText, "r3"); err == nil {
		t.Error("a ref created with no branch has a record")
	}
}

func positionsDeleteAndPurge(t *testing.T, s meta.Store) {
	const path = "repo_pos"
	rt := text(path)
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: path, Name: path, Owner: "o"}, rt, commitA))
	for _, ref := range []string{"main", "other"} {
		if ref == "other" {
			_, err := s.MergeRefNumbered(ctx, rt, ref, 0, commitA, meta.WriterMerge, meta.Numbering{Branch: &meta.Branch{Ref: "main", N: 1}}, nil)
			ok(t, err)
		}
		ok(t, acquire(s, rt, ref, "o1", t0, t0.Add(lease)))
		if got, err := s.AppendPositions(ctx, rt, ref, "o1", t0, "", []string{commitA, sha(1)}); err != nil || !got {
			t.Fatalf("append on %s = %v, %v", ref, got, err)
		}
		ok(t, s.StagePositions(ctx, rt, ref, "st", 1, []string{commitA}, t0))
	}
	r, err := s.Ref(ctx, rt, "other")
	ok(t, err)
	ok(t, s.MergeDeleteRef(ctx, rt, "other", r.Generation, meta.WriterMerge, nil))
	if got, _ := s.PositionTop(ctx, rt, "other"); got.N != 0 {
		t.Errorf("the deleted ref keeps rows: %+v", got)
	}
	if _, err := s.PositionBranch(ctx, rt, "other"); err == nil {
		t.Error("the deleted ref keeps its branch record")
	}
	if got, _ := s.PositionTop(ctx, rt, "main"); got.N != 2 {
		t.Errorf("another ref lost rows: %+v", got)
	}
	_, err = s.DeleteRepo(ctx, path, rt, t0)
	ok(t, err)
	for range 10 {
		res, err := s.PurgeRepo(ctx, rt, 100, "")
		ok(t, err)
		if res.Changed == 0 {
			break
		}
	}
	if got, _ := s.PositionTop(ctx, rt, "main"); got.N != 0 {
		t.Errorf("a purged repo keeps rows: %+v", got)
	}
	is(t, s.StagePositions(ctx, rt, "main", "x", 1, []string{commitA}, t0), meta.ErrRepoDeleted)
}
