package metatest

import (
	"errors"
	"reflect"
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
	m, err := s.StartMove(ctx, movedText, "east")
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
	_, err := s.StartMove(ctx, movedText, "east")
	is(t, err, meta.ErrNotFound)
	seedMoved(t, s)
	is(t, s.HoldMove(ctx, movedText, "run", time.Hour), meta.ErrNotFound)
	startMove(t, s)
	startMove(t, s)
	_, err = s.StartMove(ctx, movedText, "west")
	is(t, err, meta.ErrMoveDiffers)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	is(t, s.HoldMove(ctx, movedText, "other", time.Hour), meta.ErrHoldLost)
	if m, err := s.StartMove(ctx, movedText, "east"); err != nil || m.HoldUntil.IsZero() {
		t.Errorf("a held move = %+v, %v", m, err)
	}
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	ok(t, s.HoldMove(ctx, movedText, "run", 0))
	ok(t, s.HoldMove(ctx, movedText, "other", time.Hour))
	is(t, s.HoldMove(ctx, movedText, "run", 0), meta.ErrHoldLost)
}

// switchOf is the switch of a run that has the refs and the rules of now at the home.
func switchOf(t *testing.T, s meta.Store) (meta.HomeSwitch, meta.AuditEntry) {
	t.Helper()
	refs, err := s.Refs(ctx, movedText)
	ok(t, err)
	rules, err := s.RefRules(ctx, movedText)
	ok(t, err)
	return meta.HomeSwitch{Repo: movedText, Home: "east", Token: "run", Refs: refs, Rules: rules, Guards: meta.HomeGuards{Forward: []string{"main"}, Fixed: []string{}}, Accepted: map[string]string{"main": commitA}},
		meta.RepoAudit(meta.HomeMoveRoute, meta.HomeMoved+" east", movedText, "", homeActor)
}

const rulesSet = movedText + " fixed  set"

func setRules(s meta.Store, protected, fixed string) error {
	return errors.Join(s.SetProtectedRefs(ctx, movedText, []string{protected}), s.SetFixedRefs(ctx, movedText, []string{fixed}, meta.RepoAudit("fixed", "set", movedText, "", homeActor)))
}

func moveSwitchRefuses(t *testing.T, s meta.Store) {
	seedMoved(t, s)
	for _, name := range []string{"a", "b&<\"é"} {
		_, err := s.MergeRef(ctx, movedText, name, 0, commitB)
		ok(t, err)
	}
	w, e := switchOf(t, s)
	is(t, s.SwitchHome(ctx, w, e), meta.ErrHoldLost)
	startMove(t, s)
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
		"a change of the protected refs": func(meta.Ref) error { return setRules(s, "main", "v*") },
		"a change of the fixed refs":     func(meta.Ref) error { return setRules(s, "none", "w*") },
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
	wantRepoAudit(t, s, rulesSet, rulesSet, rulesSet)
}

func moveSwitches(t *testing.T, s meta.Store) {
	seedMoved(t, s)
	_, err := s.MergeRef(ctx, movedText, "b&<\"é", 0, commitB)
	ok(t, err)
	ok(t, setRules(s, "main", "v<*"))
	startMove(t, s)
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
		"start":   func() error { _, err := s.StartMove(ctx, movedText, "east"); return err }(),
		"hold":    s.HoldMove(ctx, movedText, "run", time.Hour),
		"abandon": s.AbandonMove(ctx, movedText),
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
	ok(t, s.AbandonMove(ctx, movedText))
	startMove(t, s)
	ok(t, s.HoldMove(ctx, movedText, "run", time.Hour))
	ok(t, s.AbandonMove(ctx, movedText))
	_, err := s.MergeRef(ctx, movedText, "main", main.Generation, commitB)
	ok(t, err)
	is(t, s.HoldMove(ctx, movedText, "run", time.Hour), meta.ErrNotFound)
	startMove(t, s)
	w, e := switchOf(t, s)
	_, err = s.DeleteRepo(ctx, movedPath, movedText, t0)
	ok(t, err)
	_, err = s.StartMove(ctx, movedText, "east")
	is(t, err, meta.ErrRepoDeleted)
	is(t, s.HoldMove(ctx, movedText, "run", time.Hour), meta.ErrRepoDeleted)
	is(t, s.SwitchHome(ctx, w, e), meta.ErrRepoDeleted)
	is(t, s.AbandonMove(ctx, movedText), meta.ErrRepoDeleted)
}
