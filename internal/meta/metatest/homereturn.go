package metatest

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"go.majorcontext.com/motte/meta"
)

var returnCases = []struct {
	name string
	fn   func(*testing.T, meta.Store)
}{
	{"a close needs the move of the key, the hold, no open land and the same refs", closeRefuses},
	{"a closed repo takes no write and shows its last refs to one key", closeCloses},
	{"proven commits stay until the repo goes", provenStay},
	{"an open needs the home that it takes the place of", openRefuses},
	{"an open takes the refs and the rules of the home once", openOpens},
	{"a late call of an earlier time with the same home changes nothing", lateCalls},
	{"a closed copy opens again for its key, with a permit and its home ID", closedOpens},
	{"a move to a closed copy has no guards until it is finished", openingFinishes},
}

const kidWest, kidOther = "sk_west", "sk_other"

func returnAudit(result string) meta.AuditEntry {
	return meta.RepoAudit(meta.HomeMoveRoute, result, movedText, "", homeActor)
}

func closeOf(t *testing.T, s meta.Store) meta.HomeClose {
	t.Helper()
	refs, err := s.Refs(ctx, movedText)
	ok(t, err)
	return meta.HomeClose{Repo: movedText, HomeID: homeID(t, s), Kid: kidWest, Token: "run", Refs: refs}
}

func closeRefuses(t *testing.T, s meta.Store) {
	is(t, s.CloseHome(ctx, meta.HomeClose{Repo: movedText, Kid: kidWest, Token: "run"}, returnAudit(meta.HomeClosed)), meta.ErrNotFound)
	seedMoved(t, s)
	refused := func(change func(*meta.HomeClose), want error) {
		t.Helper()
		c := closeOf(t, s)
		change(&c)
		is(t, s.CloseHome(ctx, c, returnAudit(meta.HomeClosed)), want)
	}
	same := func(*meta.HomeClose) {}
	refused(same, meta.ErrNotFound)
	startMove(t, s)
	takeStep(t, s)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	refused(same, meta.ErrMoveDiffers)
	refused(func(c *meta.HomeClose) { c.Kid = "" }, meta.ErrMoveDiffers)
	_, err := s.StartMove(ctx, movedText, "east", kidWest, "")
	is(t, err, meta.ErrMoveDiffers)
	ok(t, s.AbandonMove(ctx, movedText, stepOf("a")))
	m, err := s.StartMove(ctx, movedText, "west", kidWest, "")
	if err != nil || m.Kid != kidWest || m.Home != "west" {
		t.Fatalf("move back = %+v, %v", m, err)
	}
	_, err = s.StartMove(ctx, movedText, "west", kidOther, "")
	is(t, err, meta.ErrMoveDiffers)
	refused(same, meta.ErrHoldLost)
	_, err = s.EnqueueLand(ctx, meta.LandRequest{ID: "l1", Repo: movedText, Ref: "main", Base: commitA, Head: commitB, Kind: meta.WriterMerge}, t0)
	ok(t, err)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	refused(func(c *meta.HomeClose) { c.Kid = kidOther }, meta.ErrMoveDiffers)
	refused(func(c *meta.HomeClose) { c.Token = "other" }, meta.ErrHoldLost)
	refused(same, meta.ErrLandsOpen)
	ok(t, acquire(s, movedText, "main", "leader", t0, t0.Add(lease)))
	early := closeOf(t, s)
	_, err = s.LandRef(ctx, meta.LandMove{Repo: movedText, Ref: "main", Old: commitA, New: commitB, Kind: meta.WriterMerge, Results: []meta.LandDone{{ID: "l1", Result: "{}", Landed: true}}}, "leader", t0)
	ok(t, err)
	is(t, s.CloseHome(ctx, early, returnAudit(meta.HomeClosed)), meta.ErrRefsMoved)
	refused(func(c *meta.HomeClose) { c.Refs = nil }, meta.ErrRefsMoved)
	refused(func(c *meta.HomeClose) { c.Refs = append(c.Refs, meta.Ref{Name: "x", Commit: commitA, Generation: 1}) }, meta.ErrRefsMoved)
	ok(t, s.HoldMove(ctx, movedText, "run", 0))
	refused(same, meta.ErrHoldLost)
	w, e := switchOf(t, s)
	w.Home = "west"
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	takeStep(t, s)
	is(t, s.SwitchHome(ctx, w, e), meta.ErrHoldLost)
	if r, err := s.Repo(ctx, movedPath); err != nil || r.Home != "" {
		t.Errorf("repo after the refused closes = %+v, %v", r, err)
	}
	wantRepoAudit(t, s)
}

func closeCloses(t *testing.T, s meta.Store) {
	main := seedMoved(t, s)
	gone, err := s.MergeRef(ctx, movedText, "gone", 0, commitB)
	ok(t, err)
	ok(t, s.MergeDeleteRef(ctx, movedText, "gone", gone.Generation, meta.WriterMerge, nil))
	ok(t, setRules(s, "main", "v<*"))
	_, err = s.ClosedHome(ctx, movedText, kidWest)
	is(t, err, meta.ErrHomeHere)
	is(t, s.RekeyClosed(ctx, meta.HomeRekey{Repo: movedText, HomeID: homeID(t, s), Home: "west", Kid: kidWest, Next: kidOther}, returnAudit(meta.HomeRekeyed)), meta.ErrHomeHere)
	_, err = s.StartMove(ctx, movedText, "west", kidWest, "")
	ok(t, err)
	takeStep(t, s)
	ok(t, s.PutMovedRefs(ctx, movedText, stepOf("a"), []meta.MovedRef{{Name: "main", Commit: commitA}}))
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	c := closeOf(t, s)
	ok(t, s.CloseHome(ctx, c, returnAudit(meta.HomeClosed)))
	ok(t, s.CloseHome(ctx, c, returnAudit(meta.HomeClosed)))
	if left, err := s.MovedRefs(ctx, movedText); err != nil || len(left) != 0 {
		t.Errorf("refs of the move after the close = %+v, %v", left, err)
	}
	var elsewhere *meta.HomeElsewhere
	west := func(name string, err error) {
		t.Helper()
		if !errors.As(err, &elsewhere) || elsewhere.Home != "west" {
			t.Errorf("%s = %v, want HomeElsewhere of west", name, err)
		}
	}
	for name, fn := range everyRefWrite(s, movedText, main.Generation) {
		west(name, fn())
	}
	_, err = s.StartMove(ctx, movedText, "west", kidWest, "")
	west("start", err)
	west("hold", s.HoldMove(ctx, movedText, "run", time.Hour))
	other := c
	other.Kid = kidOther
	west("a close for another key", s.CloseHome(ctx, other, returnAudit(meta.HomeClosed)))
	west("an open of a closed repo", s.OpenHome(ctx, meta.HomeOpen{Repo: movedText, Home: "west"}, returnAudit(meta.HomeOpened)))
	is(t, s.SetHomeGuards(ctx, movedText, homeID(t, s), meta.HomeGuards{}, returnAudit("guards")), meta.ErrHomeClosed)
	if r, err := s.Repo(ctx, movedPath); err != nil || r.Guards != nil {
		t.Errorf("a closed repo with new guards = %+v, %v", r, err)
	}
	if n, err := s.AddHomeRefs(ctx, movedText, homeID(t, s), map[string]string{"main": commitA}); n != 0 {
		t.Errorf("accepted commits of a closed repo = %d, %v", n, err)
	}
	last := func(kid string) {
		t.Helper()
		got, err := s.ClosedHome(ctx, movedText, kid)
		if err != nil || got.Home != "west" || !slices.Equal(got.Refs, []meta.Ref{main}) || got.Generation < gone.Generation ||
			!reflect.DeepEqual(got.Rules, meta.RefRules{Protected: []string{"main"}, Fixed: []string{"v<*"}}) {
			t.Errorf("closed home = %+v, %v", got, err)
		}
	}
	last(kidWest)
	for _, kid := range []string{"", kidOther} {
		_, err = s.ClosedHome(ctx, movedText, kid)
		is(t, err, meta.ErrClosedToOther)
	}
	is(t, s.RekeyClosed(ctx, meta.HomeRekey{Repo: movedText, HomeID: homeID(t, s), Home: "west", Kid: kidOther, Next: kidOther}, returnAudit(meta.HomeRekeyed)), meta.ErrClosedToOther)
	west("a new key of another server", s.RekeyClosed(ctx, meta.HomeRekey{Repo: movedText, HomeID: homeID(t, s), Home: "north", Kid: kidWest, Next: kidOther}, returnAudit(meta.HomeRekeyed)))
	last(kidWest)
	ok(t, s.RekeyClosed(ctx, meta.HomeRekey{Repo: movedText, HomeID: homeID(t, s), Home: "west", Kid: kidWest, Next: kidOther}, returnAudit(meta.HomeRekeyed)))
	last(kidOther)
	_, err = s.ClosedHome(ctx, movedText, kidWest)
	is(t, err, meta.ErrClosedToOther)
	row := movedText + " " + meta.HomeMoveRoute + "  "
	wantRepoAudit(t, s, row+meta.HomeRekeyed, row+meta.HomeClosed, rulesSet)
	_, err = s.DeleteRepo(ctx, movedPath, movedText, t0)
	ok(t, err)
	_, err = s.ClosedHome(ctx, movedText, kidOther)
	is(t, err, meta.ErrRepoDeleted)
	is(t, s.CloseHome(ctx, c, returnAudit(meta.HomeClosed)), meta.ErrRepoDeleted)
}

func openRefuses(t *testing.T, s meta.Store) {
	o := meta.HomeOpen{Repo: movedText, Home: "east", Refs: []meta.Ref{{Name: "main", Commit: commitB}}}
	refused := func(want error) {
		t.Helper()
		is(t, s.OpenHome(ctx, o, returnAudit(meta.HomeOpened)), want)
	}
	refused(meta.ErrNotFound)
	opensAboveFirst(t, s)
	main := seedMoved(t, s)
	before := eventCount(t, s)
	refused(meta.ErrHomeHere)
	if r, err := s.Ref(ctx, movedText, "main"); err != nil || r != main {
		t.Errorf("main after a refused open = %+v, %v, want %+v", r, err, main)
	}
	awayMoved(t, s)
	_, err := s.ClosedHome(ctx, movedText, "")
	is(t, err, meta.ErrClosedToOther)
	o.Home, o.HomeID = "west", homeID(t, s)
	var elsewhere *meta.HomeElsewhere
	if err := s.OpenHome(ctx, o, returnAudit(meta.HomeOpened)); !errors.As(err, &elsewhere) || elsewhere.Home != "east" {
		t.Errorf("an open in place of another home = %v", err)
	}
	if n := eventCount(t, s); n != before {
		t.Errorf("%d events after the refused opens, want %d", n, before)
	}
	o.Home = "east"
	_, err = s.DeleteRepo(ctx, movedPath, movedText, t0)
	ok(t, err)
	refused(meta.ErrRepoDeleted)
}

// opensAboveFirst opens a repo of a server that gave no generation yet, whose home gave one.
func opensAboveFirst(t *testing.T, s meta.Store) {
	t.Helper()
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: homedPath, Name: "n", Owner: "o1", Home: "east"}, homedText, ""))
	ok(t, s.OpenHome(ctx, meta.HomeOpen{Repo: homedText, Home: "east", Refs: []meta.Ref{{Name: "main", Commit: commitA, Generation: 1}}, Generation: 1}, returnAudit(meta.HomeOpened)))
	if r, err := s.Ref(ctx, homedText, "main"); err != nil || r.Generation <= 1 {
		t.Errorf("the first ref of a new server = %+v, %v, want a generation above 1", r, err)
	}
}

// awayMoved switches the moved repo to the home east.
func marked(t *testing.T, s meta.Store, id string) string {
	t.Helper()
	mark, err := s.MarkHome(ctx, movedText, id)
	ok(t, err)
	return mark
}

// endsMarks requires that each write of the guards or of an accepted commit stops an open that was marked before it. Else the
// open could remove a commit that a read through another replica accepted while the open compared.
func endsMarks(t *testing.T, s meta.Store, o meta.HomeOpen) {
	t.Helper()
	_, err := s.MarkHome(ctx, movedText, "hm_over")
	is(t, err, meta.ErrHomeChanged)
	_, err = s.MarkHome(ctx, movedText+"x", o.HomeID)
	is(t, err, meta.ErrNotFound)
	before := len(allEvents(t, s))
	for _, write := range []func() error{
		func() error { marked(t, s, o.HomeID); return nil },
		func() error {
			_, err := s.AddHomeRefs(ctx, movedText, o.HomeID, map[string]string{"v1": commitA})
			return err
		},
		func() error {
			return s.MoveHomeRef(ctx, meta.HomeRefMove{Repo: movedText, HomeID: o.HomeID, Name: "v1", Old: commitA, Commit: commitB})
		},
		func() error {
			return s.AcceptHomeRef(ctx, meta.HomeRefMove{Repo: movedText, HomeID: o.HomeID, Name: "v1", Old: commitB}, returnAudit("gone"))
		},
		func() error {
			return s.SetHomeGuards(ctx, movedText, o.HomeID, meta.HomeGuards{Forward: []string{"v1"}}, returnAudit("guards"))
		},
	} {
		o.Mark = marked(t, s, o.HomeID)
		ok(t, write())
		is(t, s.OpenHome(ctx, o, returnAudit(meta.HomeOpened)), meta.ErrMarkOver)
	}
	if now := len(allEvents(t, s)); now != before {
		t.Errorf("%d events after the opens with a mark that was over, want %d", now, before)
	}
	wantHomeRefs(t, s, movedText, map[string]string{"main": commitA})
}

func awayMoved(t *testing.T, s meta.Store) {
	t.Helper()
	startMove(t, s)
	takeStep(t, s)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	w, e := switchOf(t, s)
	ok(t, s.SwitchHome(ctx, w, e))
}

func allEvents(t *testing.T, s meta.Store) (out []meta.Event) {
	t.Helper()
	for part := range meta.Partitions {
		events, err := s.Events(ctx, part, 0, 1000)
		ok(t, err)
		for i, e := range events {
			if e.Seq != int64(i+1) {
				t.Errorf("event %d of partition %d has the number %d", i+1, part, e.Seq)
			}
		}
		out = append(out, events...)
	}
	return out
}

func openOpens(t *testing.T, s meta.Store) {
	seedMoved(t, s)
	put := func(name, commit string) meta.Ref {
		t.Helper()
		r, err := s.MergeRef(ctx, movedText, name, 0, commit)
		ok(t, err)
		return r
	}
	put("same", commitA)
	gone, kept := put("gone", commitB), put("up/main", commitA)
	ok(t, setRules(s, "main", "old"))
	for _, ref := range []string{"main", "gone"} {
		ok(t, acquire(s, movedText, ref, "leader", t0, t0.Add(lease)))
		_, err := s.AppendPositions(ctx, movedText, ref, "leader", t0, "", []string{commitA})
		ok(t, err)
	}
	awayMoved(t, s)
	id := homeID(t, s)
	before := len(allEvents(t, s))
	given := []meta.Ref{{Name: "main", Commit: commitC, Generation: 7}, {Name: "same", Commit: commitA, Generation: 9}, {Name: "up/other", Commit: commitA, Generation: 3}}
	const many = 1001
	for i := range many {
		given = append(given, meta.Ref{Name: fmt.Sprintf("n%04d", i), Commit: commitB, Generation: int64(i + 1)})
	}
	const floor = 5000
	o := meta.HomeOpen{Repo: movedText, Home: "east", HomeID: id, Keep: "up/", Refs: given, Rules: meta.RefRules{Protected: []string{"main"}, Fixed: []string{"v<*"}}, Generation: floor}
	ok(t, s.OpenHome(ctx, o, returnAudit(meta.HomeOpened+" east")))
	check := func() {
		t.Helper()
		refs, err := s.Refs(ctx, movedText)
		ok(t, err)
		want, stored, seen := map[string]string{kept.Name: kept.Commit}, map[string]meta.Ref{}, map[int64]bool{}
		for _, r := range given {
			if r.Name != "up/other" {
				want[r.Name] = r.Commit
			}
		}
		if len(refs) != len(want) {
			t.Errorf("%d refs, want %d", len(refs), len(want))
		}
		for _, r := range refs {
			if r.Commit != want[r.Name] || seen[r.Generation] || (r.Generation > floor) == (r.Name == kept.Name) {
				t.Fatalf("ref = %+v, want the commit %s and its own generation above %d", r, want[r.Name], floor)
			}
			stored[r.Name], seen[r.Generation] = r, true
		}
		if stored[kept.Name] != kept {
			t.Errorf("kept ref = %+v, want %+v", stored[kept.Name], kept)
		}
		byRef := map[string]meta.Event{}
		events := allEvents(t, s)
		for _, e := range events {
			if e.Kind == meta.WriterOperator {
				byRef[e.Ref] = e
			}
		}
		if len(events) != before+many+2 || len(byRef) != many+2 {
			t.Errorf("%d new events for %d refs, want %d", len(events)-before, len(byRef), many+2)
		}
		for name, w := range map[string]meta.Event{
			"main":  {Old: commitA, New: commitC, Generation: stored["main"].Generation},
			"n0000": {New: commitB, Generation: stored["n0000"].Generation},
			"n1000": {New: commitB, Generation: stored["n1000"].Generation},
			"gone":  {Old: commitB, Generation: gone.Generation},
		} {
			if e := byRef[name]; e.Old != w.Old || e.New != w.New || e.Generation != w.Generation || e.At.IsZero() {
				t.Errorf("event of %s = %+v, want %+v", name, e, w)
			}
		}
	}
	check()
	is(t, s.OpenHome(ctx, o, returnAudit(meta.HomeOpened+" east")), meta.ErrHomeHere)
	check()
	if r, err := s.Repo(ctx, movedPath); err != nil || r.Home != "" || r.Guards != nil {
		t.Errorf("repo after the open = %+v, %v", r, err)
	}
	if rules, err := s.RefRules(ctx, movedText); err != nil || !reflect.DeepEqual(rules, o.Rules) {
		t.Errorf("rules after the open = %+v, %v", rules, err)
	}
	wantHomeRefs(t, s, movedText, map[string]string{})
	for ref, want := range map[string]int64{"main": 1, "gone": 0} {
		if top, err := s.PositionTop(ctx, movedText, ref); err != nil || top.N != want {
			t.Errorf("top position of %s = %+v, %v, want %d", ref, top, err, want)
		}
	}
	row := movedText + " " + meta.HomeMoveRoute + "  "
	wantRepoAudit(t, s, row+"back from east", row+"moved east", rulesSet)
	main, err := s.Ref(ctx, movedText, "main")
	ok(t, err)
	next, err := s.MergeRef(ctx, movedText, "new", 0, commitA)
	ok(t, err)
	if next.Generation <= main.Generation {
		t.Errorf("the next generation is %d after %d", next.Generation, main.Generation)
	}
}

// lateCalls moves a repository to one home, back and there again, and then sends the calls of before once more. Only the
// home ID tells the two times apart.
func lateCalls(t *testing.T, s meta.Store) {
	seedMoved(t, s)
	seen := map[string]bool{}
	next := func() string {
		t.Helper()
		id := homeID(t, s)
		if seen[id] {
			t.Errorf("the home ID %q came twice", id)
		}
		seen[id] = true
		return id
	}
	here := next()
	awayMoved(t, s)
	away := next()
	open := meta.HomeOpen{Repo: movedText, Home: "east", HomeID: away, Refs: []meta.Ref{{Name: "main", Commit: commitB}}}
	tips := []meta.HomeTip{{Name: "main", Commit: commitB, Generation: 9}}
	ok(t, s.AddHomeTips(ctx, movedText, away, tips))
	ok(t, s.OpenHome(ctx, open, returnAudit(meta.HomeOpened)))
	next()
	awayMoved(t, s)
	open.HomeID = next()
	row, err := s.Repo(ctx, movedPath)
	ok(t, err)
	entries, _, err := s.Audit(ctx, meta.AuditFilter{}, "", 100)
	ok(t, err)
	late := open
	late.HomeID = away
	is(t, s.OpenHome(ctx, late, returnAudit(meta.HomeOpened)), meta.ErrHomeChanged)
	_, err = s.AddHomeRefs(ctx, movedText, away, map[string]string{"late": commitC})
	is(t, err, meta.ErrHomeChanged)
	is(t, s.AddHomeTips(ctx, movedText, away, tips), meta.ErrHomeChanged)
	move := meta.HomeRefMove{Repo: movedText, HomeID: away, Name: "main", Old: commitA, Commit: commitC}
	is(t, s.MoveHomeRef(ctx, move), meta.ErrHomeChanged)
	is(t, s.AcceptHomeRef(ctx, move, returnAudit("late")), meta.ErrHomeChanged)
	wantReplaced(t, s, "accepted main "+commitA, "stored main "+commitA, "tip main "+commitB)
	is(t, s.SetHomeGuards(ctx, movedText, away, meta.HomeGuards{}, returnAudit("late")), meta.ErrHomeChanged)
	if now, err := s.Repo(ctx, movedPath); err != nil || !reflect.DeepEqual(now, row) {
		t.Errorf("repo after the late calls = %+v, %v, want %+v", now, err, row)
	}
	wantHomeRefs(t, s, movedText, map[string]string{"main": commitA})
	wantTips(t, s, movedText, nil)
	if now, _, err := s.Audit(ctx, meta.AuditFilter{}, "", 100); err != nil || len(now) != len(entries) {
		t.Errorf("%d audit entries after the late calls, %v, want %d", len(now), err, len(entries))
	}

	endsMarks(t, s, open)
	open.Mark = marked(t, s, open.HomeID)
	ok(t, s.OpenHome(ctx, open, returnAudit(meta.HomeOpened)))
	_, err = s.MarkHome(ctx, movedText, open.HomeID)
	is(t, err, meta.ErrHomeHere)
	next()
	startMove(t, s)
	takeStep(t, s)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	w, e := switchOf(t, s)
	w.HomeID = here
	is(t, s.SwitchHome(ctx, w, e), meta.ErrHomeChanged)
	ok(t, s.AbandonMove(ctx, movedText, stepOf("a")))
	_, err = s.StartMove(ctx, movedText, "west", kidWest, "")
	ok(t, err)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	c := closeOf(t, s)
	early := c
	early.HomeID = here
	is(t, s.CloseHome(ctx, early, returnAudit(meta.HomeClosed)), meta.ErrHomeChanged)
	ok(t, s.CloseHome(ctx, c, returnAudit(meta.HomeClosed)))
	next()
	is(t, s.RekeyClosed(ctx, meta.HomeRekey{Repo: movedText, Home: "west", HomeID: c.HomeID, Kid: kidWest, Next: kidOther}, returnAudit(meta.HomeRekeyed)), meta.ErrHomeChanged)
	_, err = s.ClosedHome(ctx, movedText, kidWest)
	ok(t, err)
}

func provenStay(t *testing.T, s meta.Store) {
	add := func(commits ...string) error { return s.AddProven(ctx, movedText, commits) }
	is(t, add(commitA), meta.ErrNotFound)
	seedMoved(t, s)
	is(t, add(commitA), meta.ErrNotFound)
	want := func(commits ...string) {
		t.Helper()
		if got, err := s.ProvenCommits(ctx, movedText); err != nil || !slices.Equal(got, commits) {
			t.Errorf("proven commits = %v, %v, want %v", got, err, commits)
		}
	}
	want()
	startMove(t, s)
	takeStep(t, s)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	w, e := switchOf(t, s)
	ok(t, s.SwitchHome(ctx, w, e))
	ok(t, add(commitB))
	ok(t, add(commitB, commitA))
	ok(t, add())
	want(commitA, commitB)
	many := make([]string, 5001)
	for i := range many {
		many[i] = fmt.Sprintf("f%039x", i)
	}
	ok(t, add(many...))
	want(append([]string{commitA, commitB}, many...)...)
	tombstone(t, s, movedPath, t0)
	is(t, add(commitA), meta.ErrRepoDeleted)
	purgeAll(t, s, movedText)
	want()
}

func opened(refs ...meta.Ref) meta.HomeOpen {
	return meta.HomeOpen{Repo: movedText, Home: "west", Kid: kidWest, NextID: "hm_next", Refs: refs, Generation: 1000}
}

func wantReplaced(t *testing.T, s meta.Store, want ...string) {
	t.Helper()
	refs, err := s.ReplacedRefs(ctx, movedText, meta.ReplacedRef{}, 1)
	ok(t, err)
	if len(refs) == 1 {
		rest, err := s.ReplacedRefs(ctx, movedText, refs[0], 1000)
		ok(t, err)
		refs = append(refs, rest...)
	}
	var got []string
	for _, r := range refs {
		if got = append(got, r.Kind+" "+r.Name+" "+r.Commit); r.At.Before(t0) {
			t.Errorf("%s has the time %v", r.Name, r.At)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("replaced refs = %q, want %q", got, want)
	}
}

func acceptsClosed(t *testing.T, s meta.Store) {
	t.Helper()
	accept := func(name, old, commit string) error {
		return s.AcceptHomeRef(ctx, meta.HomeRefMove{Repo: movedText, HomeID: homeID(t, s), Name: name, Old: old, Commit: commit}, returnAudit("accept"))
	}
	refuse := func(name, old, current string) {
		t.Helper()
		var lost *meta.HomeRefConflict
		if err := accept(name, old, commitC); !errors.As(err, &lost) || lost.Current != current {
			t.Errorf("an accept of %s from %q = %v, want a conflict with %q", name, old, err, current)
		}
	}
	last, err := s.ClosedHome(ctx, movedText, kidWest)
	ok(t, err)
	refuse("main", commitB, commitA)
	refuse("none", commitA, "")
	ok(t, accept("main", commitA, commitB))
	refuse("main", commitA, commitB)
	ok(t, accept("main", commitB, ""))
	wantHomeRefs(t, s, movedText, map[string]string{"main": ""})
	refuse("main", commitB, commitA)
	ok(t, accept("main", commitA, commitB))
	is(t, s.MoveHomeRef(ctx, meta.HomeRefMove{Repo: movedText, HomeID: homeID(t, s), Name: "main", Old: commitB, Commit: commitC}), meta.ErrNotFound)
	if now, err := s.ClosedHome(ctx, movedText, kidWest); err != nil || !reflect.DeepEqual(now, last) {
		t.Errorf("the closed home after the accepts = %+v, %v, want %+v", now, err, last)
	}
}

func closedOpens(t *testing.T, s meta.Store) {
	seedMoved(t, s)
	permit := meta.HomePermit{Repo: movedText, HomeID: homeID(t, s), Kid: kidWest, For: time.Hour}
	is(t, s.PermitOpen(ctx, permit, returnAudit(meta.HomePermitted)), meta.ErrHomeHere)
	_, err := s.StartMove(ctx, movedText, "west", kidWest, "")
	ok(t, err)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	ok(t, s.CloseHome(ctx, closeOf(t, s), returnAudit(meta.HomeClosed)))
	ok(t, s.AddProven(ctx, movedText, []string{commitB}))
	if got, err := s.ProvenCommits(ctx, movedText); err != nil || !slices.Equal(got, []string{commitB}) {
		t.Errorf("proven commits of a closed repo = %v, %v", got, err)
	}
	o := opened(meta.Ref{Name: "main", Commit: commitB}, meta.Ref{Name: "topic", Commit: commitC})
	o.HomeID = homeID(t, s)
	permit.HomeID = o.HomeID
	open := func() error { return s.OpenHome(ctx, o, returnAudit(meta.HomeReopened)) }
	permitted := func(kid string) error {
		home, id, err := s.OpenPermit(ctx, movedText, kid)
		if err == nil && (home != "west" || id != o.HomeID) {
			t.Errorf("open permit = %q, %q", home, id)
		}
		return err
	}
	acceptsClosed(t, s)
	is(t, open(), meta.ErrNoPermit)
	is(t, permitted(kidWest), meta.ErrNoPermit)
	bad := permit
	bad.Kid = kidOther
	is(t, s.PermitOpen(ctx, bad, returnAudit("bad")), meta.ErrClosedToOther)
	bad = permit
	bad.HomeID = "hm_over"
	is(t, s.PermitOpen(ctx, bad, returnAudit("bad")), meta.ErrHomeChanged)
	is(t, open(), meta.ErrNoPermit)
	allow := func(d time.Duration) {
		t.Helper()
		permit.For = d
		ok(t, s.PermitOpen(ctx, permit, returnAudit(meta.HomePermitted)))
	}
	allow(time.Hour)
	ok(t, permitted(kidWest))
	is(t, permitted(kidOther), meta.ErrClosedToOther)
	allow(-time.Second)
	is(t, open(), meta.ErrNoPermit)
	is(t, permitted(kidWest), meta.ErrNoPermit)
	allow(time.Hour)
	for _, k := range []meta.HomeRekey{{Kid: kidWest, Next: kidOther}, {Kid: kidOther, Next: kidWest}} {
		k.Repo, k.Home, k.HomeID = movedText, "west", o.HomeID
		ok(t, s.RekeyClosed(ctx, k, returnAudit(meta.HomeRekeyed)))
	}
	is(t, open(), meta.ErrNoPermit)
	allow(time.Hour)
	wrong := func(change func(*meta.HomeOpen), want error) {
		t.Helper()
		late := o
		change(&late)
		is(t, s.OpenHome(ctx, late, returnAudit("bad")), want)
	}
	wrong(func(o *meta.HomeOpen) { o.Kid = kidOther }, meta.ErrClosedToOther)
	wrong(func(o *meta.HomeOpen) { o.HomeID = "hm_over" }, meta.ErrHomeChanged)
	var elsewhere *meta.HomeElsewhere
	late := o
	late.Kid = ""
	if err := s.OpenHome(ctx, late, returnAudit("bad")); !errors.As(err, &elsewhere) || elsewhere.Home != "west" {
		t.Errorf("an open of a closed repo without its key = %v", err)
	}
	o.Mark = marked(t, s, o.HomeID)
	ok(t, s.AcceptHomeRef(ctx, meta.HomeRefMove{Repo: movedText, HomeID: o.HomeID, Name: "main", Old: commitB, Commit: commitB}, returnAudit("accept")))
	is(t, open(), meta.ErrMarkOver)
	o.Mark = marked(t, s, o.HomeID)
	ok(t, open())
	if r, err := s.Repo(ctx, movedPath); err != nil || r.Home != "" || r.HomeID != "hm_next" {
		t.Errorf("repo after the open = %+v, %v", r, err)
	}
	main, err := s.Ref(ctx, movedText, "main")
	if err != nil || main.Commit != commitB || main.Generation <= o.Generation {
		t.Errorf("main after the open = %+v, %v", main, err)
	}
	_, err = s.MergeRef(ctx, movedText, "main", main.Generation, commitC)
	ok(t, err)
	before := len(allEvents(t, s))
	ok(t, open())
	if main, err = s.Ref(ctx, movedText, "main"); err != nil || main.Commit != commitC || len(allEvents(t, s)) != before {
		t.Errorf("main after a repeat of the open = %+v, %v", main, err)
	}
	wrong(func(o *meta.HomeOpen) { o.NextID = "hm_other" }, meta.ErrHomeHere)
	row := movedText + " " + meta.HomeMoveRoute + "  "
	wantRepoAudit(t, s, row+meta.HomeReopened, row+"accept", row+meta.HomePermitted, row+meta.HomeRekeyed, row+meta.HomeRekeyed, row+meta.HomePermitted, row+meta.HomePermitted, row+meta.HomePermitted, row+"accept", row+"accept", row+"accept", row+meta.HomeClosed)
	wantReplaced(t, s, "accepted main "+commitB, "stored main "+commitA)
	wantHomeRefs(t, s, movedText, nil)
	_, err = s.DeleteRepo(ctx, movedPath, movedText, t0)
	ok(t, err)
	_, err = s.PurgeRepo(ctx, movedText, 100, "")
	ok(t, err)
	wantReplaced(t, s)
}

func openingFinishes(t *testing.T, s meta.Store) {
	seedMoved(t, s)
	ok(t, setRules(s, "main", "old"))
	awayMoved(t, s)
	back := meta.HomeOpen{Repo: movedText, Home: "east", HomeID: homeID(t, s), Refs: []meta.Ref{{Name: "main", Commit: commitB}}}
	is(t, s.FinishOpen(ctx, movedText, "hm_over"), meta.ErrHomeChanged)
	_, err := s.OpeningHome(ctx, movedText, back.HomeID)
	is(t, err, meta.ErrHomeChanged)
	ok(t, s.OpenHome(ctx, back, returnAudit(meta.HomeOpened)))
	is(t, s.FinishOpen(ctx, movedText, homeID(t, s)), meta.ErrHomeHere)
	m, err := s.StartMove(ctx, movedText, "east", "", "hm_closed")
	if err != nil || m.ClosedID != "hm_closed" {
		t.Fatalf("start = %+v, %v", m, err)
	}
	_, err = s.StartMove(ctx, movedText, "east", "", "")
	is(t, err, meta.ErrMoveDiffers)
	takeStep(t, s)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	w, e := switchOf(t, s)
	is(t, s.SwitchHome(ctx, w, e), meta.ErrHoldLost)
	w.ClosedID, w.Guards = "hm_closed", meta.HomeGuards{Forward: []string{"main", "v<*"}, Fixed: []string{}}
	w.Accepted = map[string]string{"main": commitB}
	ok(t, s.SwitchHome(ctx, w, e))
	r, err := s.Repo(ctx, movedPath)
	ok(t, err)
	if r.Home != "east" || r.Guards != nil || r.Opening == nil || r.Opening.ClosedID != "hm_closed" || r.Opening.NextID == "" || !reflect.DeepEqual(r.Opening.Guards, w.Guards) {
		t.Fatalf("repo after the switch = %+v with the opening %+v", r, r.Opening)
	}
	is(t, s.SetHomeGuards(ctx, movedText, r.HomeID, w.Guards, returnAudit("bad")), meta.ErrHomeOpening)
	is(t, s.OpenHome(ctx, back, returnAudit("bad")), meta.ErrHomeChanged)
	early := back
	early.HomeID = r.HomeID
	is(t, s.OpenHome(ctx, early, returnAudit("bad")), meta.ErrHomeOpening)
	_, err = s.OpeningHome(ctx, movedText, back.HomeID)
	is(t, err, meta.ErrHomeChanged)
	last, err := s.OpeningHome(ctx, movedText, r.HomeID)
	if err != nil || !reflect.DeepEqual(last.Refs, w.Refs) || !reflect.DeepEqual(last.Rules, w.Rules) || last.Generation < w.Refs[0].Generation {
		t.Errorf("refs of the opening = %+v, %v, want %+v", last, err, w)
	}
	is(t, s.FinishOpen(ctx, movedText, back.HomeID), meta.ErrHomeChanged)
	for range 2 {
		ok(t, s.FinishOpen(ctx, movedText, r.HomeID))
		now, err := s.Repo(ctx, movedPath)
		if err != nil || now.HomeID != r.HomeID || now.Opening != nil || now.Guards == nil || !reflect.DeepEqual(*now.Guards, w.Guards) {
			t.Errorf("repo after the end of the opening = %+v, %v", now, err)
		}
	}
	ok(t, s.MoveHomeRef(ctx, meta.HomeRefMove{Repo: movedText, HomeID: r.HomeID, Name: "main", Old: commitB, Commit: commitC, Under: &w.Guards}))
	is(t, s.OpenHome(ctx, back, returnAudit("bad")), meta.ErrHomeChanged)
}
