package metatest

import (
	"errors"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"go.majorcontext.com/motte/meta"
)

var moveCases = []struct {
	name string
	fn   func(*testing.T, meta.Store)
}{
	{"a held move refuses each write of a ref and lets a queued land end", moveHolds},
	{"one run holds a move, and to one home", moveHoldRules},
	{"a switch needs the hold, no open land and the same refs", moveSwitchRefuses},
	{"a switch sets the home, the guards and the accepted commits once", moveSwitches},
	{"one step at a time has a move, until it frees it or its end", moveHasOneStep},
	{"a move remembers its refs until it ends", moveKeepsItsRefs},
	{"an abandoned move and a deleted repo leave no move", moveEnds},
}

const movedPath, movedText = "repo_moved", "native:repo_moved"

func seedMoved(t *testing.T, s meta.Store) meta.Ref {
	t.Helper()
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: movedPath, Name: "m", Owner: "o1"}, movedText, commitA))
	_, err := s.Claim(ctx, "ws1", 1, "o1", movedText)
	ok(t, err)
	r, err := s.Ref(ctx, movedText, "main")
	ok(t, err)
	return r
}

func startMove(t *testing.T, s meta.Store) {
	t.Helper()
	m, err := s.StartMove(ctx, movedText, "east", "", "")
	if err != nil || m.Home != "east" || m.StartedAt.IsZero() || !m.HoldUntil.IsZero() {
		t.Fatalf("start = %+v, %v", m, err)
	}
}

func moveHolds(t *testing.T, s meta.Store) {
	main := seedMoved(t, s)
	queue := func(id string) error {
		_, err := s.EnqueueLand(ctx, meta.LandRequest{ID: id, Repo: movedText, Ref: "main", Base: commitA, Head: commitB, Kind: meta.WriterMerge}, t0)
		return err
	}
	ok(t, queue("before"))
	startMove(t, s)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	before := eventCount(t, s)
	for name, fn := range everyRefWrite(s, movedText, main.Generation) {
		if err := fn(); !errors.Is(err, meta.ErrMoving) {
			t.Errorf("%s in a hold = %v, want ErrMoving", name, err)
		}
	}
	if n := eventCount(t, s); n != before {
		t.Errorf("%d events after the refused writes, want %d", n, before)
	}
	if r, err := s.Ref(ctx, movedText, "main"); err != nil || r != main {
		t.Errorf("main in a hold = %+v, %v, want %+v", r, err, main)
	}
	ok(t, queue("before"))
	ok(t, acquire(s, movedText, "main", "leader", t0, t0.Add(lease)))
	_, err := s.LandRef(ctx, meta.LandMove{Repo: movedText, Ref: "main", Old: commitA, New: commitB, Kind: meta.WriterMerge, Results: []meta.LandDone{{ID: "before", Result: "{}", Landed: true}}}, "leader", t0)
	ok(t, err)
	ok(t, s.HoldMove(ctx, movedText, "run", 0))
	ok(t, queue("after"))
	_, err = s.UpdateRef(ctx, movedText, "main", commitB, commitA, meta.WriterMerge, nil)
	ok(t, err)
}

func moveHoldRules(t *testing.T, s meta.Store) {
	is(t, s.HoldMove(ctx, movedText, "run", time.Hour), meta.ErrNotFound)
	_, err := s.StartMove(ctx, movedText, "east", "", "")
	is(t, err, meta.ErrNotFound)
	seedMoved(t, s)
	is(t, s.HoldMove(ctx, movedText, "run", time.Hour), meta.ErrNotFound)
	startMove(t, s)
	startMove(t, s)
	_, err = s.StartMove(ctx, movedText, "west", "", "")
	is(t, err, meta.ErrMoveDiffers)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	is(t, s.HoldMove(ctx, movedText, "other", time.Hour), meta.ErrHoldLost)
	if m, err := s.StartMove(ctx, movedText, "east", "", ""); err != nil || m.HoldUntil.IsZero() {
		t.Errorf("a held move = %+v, %v", m, err)
	}
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	ok(t, s.HoldMove(ctx, movedText, "run", 0))
	ok(t, s.HoldMove(ctx, movedText, "other", time.Hour))
	is(t, s.HoldMove(ctx, movedText, "run", 0), meta.ErrHoldLost)
}

// switchOf is the switch of a run that has the refs and the rules of now at the home.
func homeID(t *testing.T, s meta.Store) string {
	t.Helper()
	r, err := s.Repo(ctx, movedPath)
	ok(t, err)
	return r.HomeID
}

func switchOf(t *testing.T, s meta.Store) (meta.HomeSwitch, meta.AuditEntry) {
	t.Helper()
	refs, err := s.Refs(ctx, movedText)
	ok(t, err)
	rules, err := s.RefRules(ctx, movedText)
	ok(t, err)
	return meta.HomeSwitch{Repo: movedText, Home: "east", HomeID: homeID(t, s), Token: "run", Step: stepOf("a"), Refs: refs, Rules: rules, Guards: meta.HomeGuards{Forward: []string{"main"}, Fixed: []string{}}, Accepted: map[string]string{"main": commitA}},
		meta.RepoAudit(meta.HomeMoveRoute, meta.HomeMoved+" east", movedText, "", homeActor)
}

// step is a step of a move at t0 plus at, whose end is t0 plus until, and none for 0.
func step(name string, at, until time.Duration) meta.MoveStep {
	s := meta.MoveStep{Name: name, Now: t0.Add(at)}
	if until > 0 {
		s.Until = t0.Add(until)
	}
	return s
}

func stepOf(name string) meta.MoveStep { return step(name, 0, time.Hour) }

func takeStep(t *testing.T, s meta.Store) {
	t.Helper()
	_, err := s.TakeMove(ctx, movedText, stepOf("a"))
	ok(t, err)
}

func moveHasOneStep(t *testing.T, s meta.Store) {
	seedMoved(t, s)
	take := func(st meta.MoveStep, want error, end time.Duration) {
		t.Helper()
		m, err := s.TakeMove(ctx, movedText, st)
		is(t, err, want)
		if want != meta.ErrNotFound && (m.Home != "east" || !m.StepUntil.Equal(t0.Add(end))) {
			t.Errorf("take = %+v, want the end %v", m, t0.Add(end))
		}
	}
	take(step("a", 0, 10), meta.ErrNotFound, 0)
	startMove(t, s)
	micro := time.Microsecond
	take(step("a", 0, 10*micro), nil, 10*micro)
	take(step("b", 9*micro, 20*micro), meta.ErrStepRuns, 10*micro)
	ok(t, s.PutMovedRefs(ctx, movedText, step("a", 9*micro, 12*micro), nil))
	take(step("b", 11*micro, 20*micro), meta.ErrStepRuns, 12*micro)
	refs := []meta.MovedRef{{Name: "main", Commit: commitA}}
	w, e := switchOf(t, s)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	lost := func(st meta.MoveStep) {
		t.Helper()
		w.Step = st
		is(t, s.PutMovedRefs(ctx, movedText, st, refs), meta.ErrStepLost)
		is(t, s.AbandonMove(ctx, movedText, st), meta.ErrStepLost)
		is(t, s.SwitchHome(ctx, w, e), meta.ErrStepLost)
	}
	lost(step("b", 0, 20*micro))
	lost(step("a", 12*micro, 20*micro))
	take(step("b", 12*micro, 20*micro), nil, 20*micro)
	lost(step("a", 0, 20*micro))
	ok(t, s.PutMovedRefs(ctx, movedText, step("b", 13*micro, 0), nil))
	lost(step("b", 13*micro, 20*micro))
	if got, err := s.MovedRefs(ctx, movedText); err != nil || len(got) != 0 {
		t.Errorf("refs of the lost steps = %+v, %v", got, err)
	}
	take(step("c", 0, 5*micro), nil, 5*micro)
}

func moveKeepsItsRefs(t *testing.T, s meta.Store) {
	seedMoved(t, s)
	refs := map[string]meta.MovedRef{
		"main":   {Name: "main", Commit: commitA, Pending: true, Next: commitB},
		"b&<\"é": {Name: "b&<\"é", Pending: true, Next: commitB},
		"gone":   {Name: "gone", Commit: commitA, Pending: true},
	}
	a := stepOf("a")
	want := func(want map[string]meta.MovedRef) {
		t.Helper()
		if got, err := s.MovedRefs(ctx, movedText); err != nil || !maps.Equal(got, want) {
			t.Errorf("moved refs = %+v, %v, want %+v", got, err, want)
		}
	}
	begin := func() {
		t.Helper()
		startMove(t, s)
		takeStep(t, s)
		want(nil)
		ok(t, s.PutMovedRefs(ctx, movedText, a, slices.Collect(maps.Values(refs))))
		want(refs)
	}
	begin()
	refs["main"] = meta.MovedRef{Name: "main", Commit: commitB}
	ok(t, s.PutMovedRefs(ctx, movedText, a, []meta.MovedRef{refs["main"]}))
	want(refs)
	ok(t, s.AbandonMove(ctx, movedText, a))
	want(nil)
	begin()
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	w, e := switchOf(t, s)
	ok(t, s.SwitchHome(ctx, w, e))
	want(nil)
	var elsewhere *meta.HomeElsewhere
	_, err := s.TakeMove(ctx, movedText, a)
	for name, err := range map[string]error{"put": s.PutMovedRefs(ctx, movedText, a, nil), "take": err} {
		if !errors.As(err, &elsewhere) {
			t.Errorf("a late %s after the switch = %v, want HomeElsewhere", name, err)
		}
	}
}

const rulesSet = movedText + " fixed  set"

func setRules(s meta.Store, protected, fixed string) error {
	return errors.Join(s.SetProtectedRefs(ctx, movedText, []string{protected}, inTime()), setFixed(s, fixed))
}

func setFixed(s meta.Store, fixed string) error {
	return s.SetFixedRefs(ctx, movedText, []string{fixed}, inTime(), meta.RepoAudit("fixed", "set", movedText, "", homeActor))
}

func moveSwitchRefuses(t *testing.T, s meta.Store) {
	seedMoved(t, s)
	for _, name := range []string{"a", "b&<\"é"} {
		_, err := s.MergeRef(ctx, movedText, name, 0, commitB)
		ok(t, err)
	}
	w, e := switchOf(t, s)
	is(t, s.SwitchHome(ctx, w, e), meta.ErrStepLost)
	startMove(t, s)
	is(t, s.SwitchHome(ctx, w, e), meta.ErrStepLost)
	takeStep(t, s)
	is(t, s.SwitchHome(ctx, w, e), meta.ErrHoldLost)
	ok(t, setRules(s, "none", "v*"))
	hold := func(d time.Duration) { t.Helper(); ok(t, s.HoldMove(ctx, movedText, "run", d)) }
	for name, change := range map[string]func(cur meta.Ref) error{
		"a move of a ref that is not the newest": func(cur meta.Ref) error {
			_, err := s.MergeRef(ctx, movedText, "a", cur.Generation, commitC)
			return err
		},
		"a move there and back": func(cur meta.Ref) error {
			r, err := s.MergeRef(ctx, movedText, "a", cur.Generation, commitC)
			ok(t, err)
			_, err = s.MergeRef(ctx, movedText, "a", r.Generation, cur.Commit)
			return err
		},
		"a delete and a create of one ref": func(cur meta.Ref) error {
			ok(t, s.MergeDeleteRef(ctx, movedText, "a", cur.Generation, meta.WriterMerge, nil))
			_, err := s.MergeRef(ctx, movedText, "a", 0, cur.Commit)
			return err
		},
		"a change of the protected refs": func(meta.Ref) error { return s.SetProtectedRefs(ctx, movedText, []string{"main"}, inTime()) },
		"a change of the fixed refs":     func(meta.Ref) error { return setFixed(s, "w*") },
		"a new ref":                      func(meta.Ref) error { _, err := s.MergeRef(ctx, movedText, "c", 0, commitA); return err },
	} {
		w, e := switchOf(t, s)
		hold(0)
		ok(t, change(w.Refs[0]))
		hold(time.Hour)
		if err := s.SwitchHome(ctx, w, e); !errors.Is(err, meta.ErrRefsMoved) {
			t.Errorf("a switch after %s = %v, want ErrRefsMoved", name, err)
		}
	}
	w, e = switchOf(t, s)
	w.Refs[1] = w.Refs[0]
	is(t, s.SwitchHome(ctx, w, e), meta.ErrRefsMoved)
	w, e = switchOf(t, s)
	w.Token = "other"
	is(t, s.SwitchHome(ctx, w, e), meta.ErrHoldLost)
	w.Token, w.Home = "run", "west"
	is(t, s.SwitchHome(ctx, w, e), meta.ErrHoldLost)
	hold(0)
	_, err := s.EnqueueLand(ctx, meta.LandRequest{ID: "l1", Repo: movedText, Ref: "main", Base: commitA, Head: commitB, Kind: meta.WriterMerge}, t0)
	ok(t, err)
	hold(time.Hour)
	w.Home = "east"
	is(t, s.SwitchHome(ctx, w, e), meta.ErrLandsOpen)
	if r, err := s.Repo(ctx, movedPath); err != nil || r.Home != "" || r.Guards != nil {
		t.Errorf("repo after the refused switches = %+v, %v", r, err)
	}
	wantRepoAudit(t, s, rulesSet, rulesSet)
}

func moveSwitches(t *testing.T, s meta.Store) {
	seedMoved(t, s)
	_, err := s.MergeRef(ctx, movedText, "b&<\"é", 0, commitB)
	ok(t, err)
	ok(t, setRules(s, "main", "v<*"))
	startMove(t, s)
	takeStep(t, s)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	w, e := switchOf(t, s)
	ok(t, s.SwitchHome(ctx, w, e))
	ok(t, s.SwitchHome(ctx, w, e))
	if r, err := s.Repo(ctx, movedPath); err != nil || r.Home != "east" || !reflect.DeepEqual(r.Guards, &w.Guards) {
		t.Errorf("repo after the switch = %+v, %v", r, err)
	}
	wantHomeRefs(t, s, movedText, w.Accepted)
	wantRepoAudit(t, s, movedText+" "+meta.HomeMoveRoute+"  moved east", rulesSet)
	w.Home = "west"
	for name, err := range map[string]error{
		"switch":  s.SwitchHome(ctx, w, e),
		"start":   func() error { _, err := s.StartMove(ctx, movedText, "east", "", ""); return err }(),
		"hold":    s.HoldMove(ctx, movedText, "run", time.Hour),
		"abandon": s.AbandonMove(ctx, movedText, stepOf("a")),
		"write":   func() error { _, err := s.MergeRef(ctx, movedText, "new", 0, commitA); return err }(),
	} {
		var elsewhere *meta.HomeElsewhere
		if !errors.As(err, &elsewhere) || elsewhere.Home != "east" {
			t.Errorf("%s after the switch = %v, want HomeElsewhere of east", name, err)
		}
	}
}

func moveEnds(t *testing.T, s meta.Store) {
	main := seedMoved(t, s)
	is(t, s.AbandonMove(ctx, movedText, stepOf("a")), meta.ErrStepLost)
	startMove(t, s)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	takeStep(t, s)
	ok(t, s.AbandonMove(ctx, movedText, stepOf("a")))
	_, err := s.MergeRef(ctx, movedText, "main", main.Generation, commitB)
	ok(t, err)
	is(t, s.HoldMove(ctx, movedText, "run", time.Hour), meta.ErrNotFound)
	startMove(t, s)
	w, e := switchOf(t, s)
	_, err = s.DeleteRepo(ctx, movedPath, movedText, t0)
	ok(t, err)
	_, err = s.StartMove(ctx, movedText, "east", "", "")
	is(t, err, meta.ErrRepoDeleted)
	is(t, s.HoldMove(ctx, movedText, "run", time.Hour), meta.ErrRepoDeleted)
	is(t, s.SwitchHome(ctx, w, e), meta.ErrRepoDeleted)
	is(t, s.AbandonMove(ctx, movedText, stepOf("a")), meta.ErrRepoDeleted)
	is(t, s.PutMovedRefs(ctx, movedText, stepOf("a"), []meta.MovedRef{{Name: "main"}}), meta.ErrRepoDeleted)
}
