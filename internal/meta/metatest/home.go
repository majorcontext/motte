package metatest

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"go.majorcontext.com/motte/meta"
)

var homeCases = []struct {
	name string
	fn   func(*testing.T, meta.Store)
}{
	{"a repo with a home elsewhere has a row and no ref", homedCreate},
	{"a repo with a home elsewhere has its workspaces here and refuses its refs, lands and protected refs", homedRefusals},
	{"guards of a home are stored with the create and with each audited change", homedGuards},
	{"an accepted commit moves only from the commit that the caller read", homedAccepted},
	{"one of many moves of an accepted commit wins", homedAcceptedRace},
	{"a recorded tip of a home gives way only to a greater generation", homedTips},
	{"a deleted repo keeps no accepted commit and no tip", homedPurge},
	{"each home knows the creator of a workspace by a random ID of its own", homeActors},
}

const homedPath, homedText = "repo_homed", "native:repo_homed"

func createHomed(t *testing.T, s meta.Store) {
	t.Helper()
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: "repo_here", Name: "here", Owner: "o1"}, "native:repo_here", commitA))
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: homedPath, Name: "widgets", Owner: "o1", Home: "east"}, homedText, ""))
}

func eventCount(t *testing.T, s meta.Store) (n int) {
	t.Helper()
	for part := range meta.Partitions {
		events, err := s.Events(ctx, part, 0, 100)
		ok(t, err)
		n += len(events)
	}
	return n
}

func homedCreate(t *testing.T, s meta.Store) {
	createHomed(t, s)
	if r, err := s.Repo(ctx, homedPath); err != nil || r.Home != "east" || r.Name != "widgets" || r.Owner != "o1" || r.CreatedAt.IsZero() {
		t.Fatalf("repo = %+v, %v", r, err)
	}
	if r, err := s.Repo(ctx, "repo_here"); err != nil || r.Home != "" {
		t.Fatalf("repo of this server = %+v, %v", r, err)
	}
	all, err := s.Repos(ctx)
	ok(t, err)
	for _, r := range all {
		if (r.Home == "east") != (r.Path == homedPath) {
			t.Errorf("repo in the list = %+v", r)
		}
	}
	if n := eventCount(t, s); n != 1 {
		t.Errorf("%d events, want only the create of the repo of this server", n)
	}
	is(t, s.CreateRepo(ctx, meta.Repo{Path: homedPath, Name: "again", Owner: "o1", Home: "west"}, homedText, ""), meta.ErrExists)
	is(t, s.CreateRepo(ctx, meta.Repo{Path: homedPath, Name: "again", Owner: "o1"}, homedText, commitA), meta.ErrExists)
	is(t, s.CreateRepo(ctx, meta.Repo{Path: "repo_here", Name: "again", Owner: "o1", Home: "east"}, "native:repo_here", ""), meta.ErrExists)
	_, err = s.DeleteRepo(ctx, homedPath, homedText, t0)
	ok(t, err)
	is(t, s.CreateRepo(ctx, meta.Repo{Path: homedPath, Name: "again", Owner: "o1", Home: "east"}, homedText, ""), meta.ErrRepoDeleted)
	_, err = s.Refs(ctx, homedText)
	ok(t, err)
}

// everyRefWrite holds the writes of the ref main of a native repo, of its lands and of its ref rules. The generation of main is
// gen, its commit is commitA, and ws1 at epoch 1 is on the repo.
func everyRefWrite(s meta.Store, repo string, gen int64) map[string]func() error {
	update := func(old, new string) func() error {
		return func() error {
			_, err := s.UpdateRef(ctx, repo, "main", old, new, meta.WriterImport, nil)
			return err
		}
	}
	return map[string]func() error{
		"create ref":       func() error { _, err := s.SwapRef(ctx, "ws1", 1, repo, "main", 0, commitA); return err },
		"swap ref":         func() error { _, err := s.SwapRef(ctx, "ws1", 1, repo, "main", gen, commitB); return err },
		"delete ref":       func() error { return s.DeleteRef(ctx, "ws1", 1, repo, "main", gen) },
		"merge create ref": func() error { _, err := s.MergeRef(ctx, repo, "main", 0, commitA); return err },
		"merge ref":        func() error { _, err := s.MergeRef(ctx, repo, "main", gen, commitB); return err },
		"merge delete ref": func() error { return s.MergeDeleteRef(ctx, repo, "main", gen, meta.WriterMerge, nil) },
		"update create":    update("", commitA),
		"update":           update(commitA, commitB),
		"update delete":    update(commitA, ""),
		"protected refs":   func() error { return s.SetProtectedRefs(ctx, repo, []string{"main"}, inTime()) },
		"fixed refs": func() error {
			return s.SetFixedRefs(ctx, repo, []string{"main"}, inTime(), meta.RepoAudit(meta.FixedRefsRoute, meta.FixedRefsReplaced, "gh:acme/audited", "", homeActor))
		},
		"enqueue land": func() error {
			_, err := s.EnqueueLand(ctx, meta.LandRequest{ID: "l1", Repo: repo, Ref: "main", Base: commitA, Head: commitB, Kind: meta.WriterMerge}, t0)
			return err
		},
	}
}

func homedRefusals(t *testing.T, s meta.Store) {
	createHomed(t, s)
	_, err := s.Claim(ctx, "ws1", 1, "o1", homedText)
	ok(t, err)
	_, err = s.SwapOpHeads(ctx, "ws1", 1, homedText, 0, []string{opA})
	ok(t, err)
	ok(t, s.Report(ctx, "ws1", 1, homedText, 1, "", opA, commitA))
	ok(t, s.Flush(ctx, "ws1", 1, 2, opA, opB, commitB))
	ok(t, acquire(s, homedText, "main", "leader", t0, t0.Add(time.Minute)))
	writes := everyRefWrite(s, homedText, 1)
	writes["ref"] = func() error { _, err := s.Ref(ctx, homedText, "main"); return err }
	writes["refs"] = func() error { _, err := s.Refs(ctx, homedText); return err }
	writes["land ref"] = func() error {
		_, err := s.LandRef(ctx, meta.LandMove{Repo: homedText, Ref: "main", Old: commitA, New: commitB, Kind: meta.WriterMerge}, "leader", t0)
		return err
	}
	for name, fn := range writes {
		var elsewhere *meta.HomeElsewhere
		if err := fn(); !errors.As(err, &elsewhere) || elsewhere.Home != "east" {
			t.Errorf("%s = %v, want HomeElsewhere of east", name, err)
		}
	}
	if n := eventCount(t, s); n != 1 {
		t.Errorf("%d events after the refused writes, want 1", n)
	}
	if rules, err := s.RefRules(ctx, homedText); err != nil || len(rules.Protected)+len(rules.Fixed) != 0 {
		t.Errorf("ref rules = %+v, %v", rules, err)
	}
	if pending, err := s.LandPending(ctx); err != nil || len(pending) != 0 {
		t.Errorf("pending lands = %v, %v", pending, err)
	}
}

var homeActor = meta.Actor{Principal: "op@example.com", RequestID: "r1"}

func homedGuards(t *testing.T, s meta.Store) {
	createHomed(t, s)
	want := &meta.HomeGuards{Forward: []string{"main"}, Fixed: []string{"refs/tags/*"}}
	ok(t, s.CreateRepo(ctx, meta.Repo{Path: "repo_guarded", Name: "g", Owner: "o1", Home: "east", Guards: want}, "native:repo_guarded", ""))
	read := func(path string) *meta.HomeGuards {
		t.Helper()
		one, err := s.Repo(ctx, path)
		ok(t, err)
		all, err := s.Repos(ctx)
		ok(t, err)
		for _, r := range all {
			if r.Path == path && !reflect.DeepEqual(r.Guards, one.Guards) {
				t.Errorf("the list has the guards %+v, the repo %+v", r.Guards, one.Guards)
			}
		}
		return one.Guards
	}
	if g := read("repo_guarded"); !reflect.DeepEqual(g, want) {
		t.Errorf("guards after the create = %+v", g)
	}
	if g := read(homedPath); g != nil {
		t.Errorf("guards of a create without them = %+v, want nil", g)
	}
	e := func(repo string) meta.AuditEntry {
		return meta.RepoAudit(meta.HomeGuardsRoute, meta.HomeGuardsReplaced, repo, "", homeActor)
	}
	ok(t, s.SetHomeGuards(ctx, homedText, "", meta.HomeGuards{}, e(homedText)))
	if g := read(homedPath); !reflect.DeepEqual(g, &meta.HomeGuards{Forward: []string{}, Fixed: []string{}}) {
		t.Errorf("empty guards = %+v, want two empty lists", g)
	}
	is(t, s.SetHomeGuards(ctx, "native:repo_here", "", *want, e("native:repo_here")), meta.ErrNotFound)
	is(t, s.SetHomeGuards(ctx, "native:repo_none", "", *want, e("native:repo_none")), meta.ErrNotFound)
	wantRepoAudit(t, s, homedText+" "+meta.HomeGuardsRoute+"  replaced")
}

func wantRepoAudit(t *testing.T, s meta.Store, want ...string) {
	t.Helper()
	entries, _, err := s.Audit(ctx, meta.AuditFilter{}, "", 100)
	ok(t, err)
	var got []string
	for _, e := range entries {
		if e.Actor.Principal != homeActor.Principal || e.RequestID != "r1" {
			t.Errorf("audit entry = %+v", e)
		}
		got = append(got, e.Repo+" "+e.Route+" "+e.Ref+" "+e.Result)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("audit = %q, want %q", got, want)
	}
}

func wantHomeRefs(t *testing.T, s meta.Store, repo string, want map[string]string) {
	t.Helper()
	if got, err := s.HomeRefs(ctx, repo); err != nil || !maps.Equal(got, want) {
		t.Errorf("accepted commits = %v, %v, want %v", got, err, want)
	}
}

func homedAccepted(t *testing.T, s meta.Store) {
	createHomed(t, s)
	accept := meta.RepoAudit(meta.HomeAcceptRoute, meta.HomeRefAccepted, homedText, "main", homeActor)
	conflict := func(old, current string) {
		t.Helper()
		var lost *meta.HomeRefConflict
		if err := s.AcceptHomeRef(ctx, meta.HomeRefMove{Repo: homedText, Name: "main", Old: old, Commit: commitB}, accept); !errors.As(err, &lost) || lost.Current != current {
			t.Errorf("move from %q = %v, want a conflict with %q", old, err, current)
		}
	}
	conflict(commitA, "")
	wantHomeRefs(t, s, homedText, nil)
	add := func(want int, commits map[string]string) {
		t.Helper()
		if n, err := s.AddHomeRefs(ctx, homedText, "", commits); err != nil || n != want {
			t.Errorf("add %v = %d, %v, want %d", commits, n, err, want)
		}
	}
	add(2, map[string]string{"main": commitA, "refs/tags/v1": commitB})
	add(1, map[string]string{"main": commitB, "refs/tags/v2": commitA})
	add(0, map[string]string{"main": commitB})
	if c, err := s.HomeRef(ctx, homedText, "main"); err != nil || c != commitA {
		t.Errorf("accepted commit = %q, %v", c, err)
	}
	if c, err := s.HomeRef(ctx, homedText, "none"); err != nil || c != "" {
		t.Errorf("accepted commit of no ref = %q, %v", c, err)
	}
	conflict("", commitA)
	conflict(commitB, commitA)
	set := meta.RepoAudit(meta.HomeGuardsRoute, meta.HomeGuardsReplaced, homedText, "", homeActor)
	was, now := meta.HomeGuards{Forward: []string{"main"}}, meta.HomeGuards{Fixed: []string{"main"}}
	ok(t, s.SetHomeGuards(ctx, homedText, "", now, set))
	var stale *meta.HomeRefConflict
	if err := s.MoveHomeRef(ctx, meta.HomeRefMove{Repo: homedText, Name: "main", Old: commitA, Commit: commitB, Under: &was}); !errors.As(err, &stale) || stale.Current != commitA {
		t.Errorf("a move under guards that were replaced = %v, want a conflict with %s", err, commitA)
	}
	ok(t, s.MoveHomeRef(ctx, meta.HomeRefMove{Repo: homedText, Name: "main", Old: commitA, Commit: commitB, Under: &now}))
	wantHomeRefs(t, s, homedText, map[string]string{"main": commitB, "refs/tags/v1": commitB, "refs/tags/v2": commitA})
	guards := homedText + " " + meta.HomeGuardsRoute + "  replaced"
	wantRepoAudit(t, s, guards)
	ok(t, s.AcceptHomeRef(ctx, meta.HomeRefMove{Repo: homedText, Name: "main", Old: commitB, Commit: commitA}, accept))
	wantRepoAudit(t, s, homedText+" "+meta.HomeAcceptRoute+" main accepted", guards)
	ok(t, s.AcceptHomeRef(ctx, meta.HomeRefMove{Repo: homedText, Name: "main", Old: commitA}, meta.RepoAudit(meta.HomeAcceptRoute, "gone", homedText, "main", homeActor)))
	conflict(commitA, "")
	wantHomeRefs(t, s, homedText, map[string]string{"refs/tags/v1": commitB, "refs/tags/v2": commitA})
	is(t, s.MoveHomeRef(ctx, meta.HomeRefMove{Repo: "native:repo_here", Name: "main", Old: commitB, Commit: commitA}), meta.ErrNotFound)
	_, err := s.AddHomeRefs(ctx, "native:repo_here", "", map[string]string{"main": commitA})
	is(t, err, meta.ErrNotFound)
	wantHomeRefs(t, s, "native:repo_here", nil)
	if n := eventCount(t, s); n != 1 {
		t.Errorf("%d events, want only the create of the repo of this server", n)
	}
}

func homedAcceptedRace(t *testing.T, s meta.Store) {
	createHomed(t, s)
	lost := func(err error) bool { var c *meta.HomeRefConflict; return errors.As(err, &c) && c.Current != commitA }
	_, err := s.AddHomeRefs(ctx, homedText, "", map[string]string{"main": commitA})
	ok(t, err)
	onlyOneWins(t, race(func(i int) error {
		return s.MoveHomeRef(ctx, meta.HomeRefMove{Repo: homedText, Name: "main", Old: commitA, Commit: fmt.Sprintf("%040x", i+1)})
	}), lost)
}

func homeActors(t *testing.T, s meta.Store) {
	claim := func(ws string, epoch uint64, creator string) {
		t.Helper()
		_, err := s.ClaimAs(ctx, ws, meta.Claim{Epoch: epoch, Owner: "o1", Repo: repoText, Creator: creator})
		ok(t, err)
	}
	id := func(home, ws string, want meta.HomeActor) string {
		t.Helper()
		got, err := s.HomeActorID(ctx, home, ws)
		ok(t, err)
		if a, err := s.HomeActor(ctx, got); err != nil || a != want {
			t.Errorf("%s of %s is %+v, %v, want %+v", got, ws, a, err, want)
		}
		return got
	}
	ada, bob := meta.HomeActor{Home: "east", Creator: "ada@example.com"}, meta.HomeActor{Home: "east", Creator: "bob@example.com"}
	claim("ws1", 1, ada.Creator)
	claim("ws2", 1, ada.Creator)
	claim("ws3", 1, "")
	var raced sync.Map
	ok(t, errors.Join(race(func(int) error {
		got, err := s.HomeActorID(ctx, "east", "ws1")
		raced.Store(got, true)
		return err
	})...))
	first := id("east", "ws1", ada)
	raced.Range(func(got, _ any) bool {
		if got != first {
			t.Errorf("a racing call got the ID %v, want %s", got, first)
		}
		return true
	})
	if again := id("east", "ws2", ada); again != first {
		t.Errorf("two IDs of one person at one home: %s and %s", first, again)
	}
	seen := map[string]bool{first: true}
	seen[id("west", "ws1", meta.HomeActor{Home: "west", Creator: ada.Creator})] = true
	seen[id("east", "ws3", meta.HomeActor{Home: "east", Workspace: "ws3"})] = true
	claim("ws1", 2, "")
	id("east", "ws1", ada)
	claim("ws1", 2, bob.Creator)
	seen[id("east", "ws1", bob)] = true
	claim("ws1", 1, ada.Creator)
	id("east", "ws1", bob)
	if len(seen) != 4 {
		t.Errorf("IDs = %v, want 4", seen)
	}
	_, err := s.HomeActorID(ctx, "east", "ws9")
	is(t, err, meta.ErrNotFound)
	_, err = s.HomeActor(ctx, meta.NewHomeActorID())
	is(t, err, meta.ErrNotFound)
}

// wantTips compares the recorded tips of repo as "name commit generation", with " gone" for a ref that is gone.
func wantTips(t *testing.T, s meta.Store, repo string, names []string, want ...string) {
	t.Helper()
	tips, err := s.HomeTips(ctx, repo, names...)
	ok(t, err)
	var got []string
	for _, tip := range tips {
		line := fmt.Sprint(tip.Name, " ", tip.Commit, " ", tip.Generation)
		if !tip.GoneAt.IsZero() {
			line += " gone"
		}
		if tip.SeenAt.Before(t0) || !tip.GoneAt.IsZero() && tip.GoneAt.Before(tip.SeenAt) {
			t.Errorf("%s was seen at %v and gone at %v", tip.Name, tip.SeenAt, tip.GoneAt)
		}
		got = append(got, line)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("tips = %q, want %q", got, want)
	}
}

func homedTips(t *testing.T, s meta.Store) {
	createHomed(t, s)
	add := func(tips ...meta.HomeTip) { t.Helper(); ok(t, s.AddHomeTips(ctx, homedText, "", tips)) }
	end := func(tips ...meta.HomeTip) { t.Helper(); ok(t, s.EndHomeTips(ctx, homedText, "", tips)) }
	tip := func(name, commit string, generation int64) meta.HomeTip {
		return meta.HomeTip{Name: name, Commit: commit, Generation: generation}
	}
	add(tip("main", commitA, 5), tip("topic", commitA, 6))
	add(tip("main", commitB, 5), tip("topic", commitB, 4))
	wantTips(t, s, homedText, nil, "main "+commitA+" 5", "topic "+commitA+" 6")
	add(tip("main", commitB, 7), tip("topic", commitB, 5))
	end(tip("main", commitA, 5), tip("topic", commitA, 6), tip("other", commitA, 6))
	wantTips(t, s, homedText, nil, "main "+commitB+" 7", "topic "+commitA+" 6 gone")
	add(tip("topic", commitA, 6))
	wantTips(t, s, homedText, []string{"topic", "other"}, "topic "+commitA+" 6 gone")
	add(tip("topic", commitC, 8))
	wantTips(t, s, homedText, []string{"topic"}, "topic "+commitC+" 8")
	for _, write := range []func(context.Context, string, string, []meta.HomeTip) error{s.AddHomeTips, s.EndHomeTips} {
		is(t, write(ctx, "native:repo_here", "", []meta.HomeTip{tip("main", commitA, 5)}), meta.ErrNotFound)
		is(t, write(ctx, homedText, "other", []meta.HomeTip{tip("main", commitA, 7)}), meta.ErrHomeChanged)
	}
	wantTips(t, s, "native:repo_here", nil)
	wantTips(t, s, homedText, []string{"main"}, "main "+commitB+" 7")
	wantTips(t, s, homedText, []string{}, "main "+commitB+" 7", "topic "+commitC+" 8")
}

func homedPurge(t *testing.T, s meta.Store) {
	createHomed(t, s)
	tips := []meta.HomeTip{{Name: "b0", Commit: commitA, Generation: 1}, {Name: "b1", Commit: commitA, Generation: 2}, {Name: "b2", Commit: commitA, Generation: 3}}
	ok(t, s.AddHomeTips(ctx, homedText, "", tips))
	_, err := s.AddHomeRefs(ctx, homedText, "", map[string]string{"b0": commitA, "b1": commitA, "b2": commitA})
	ok(t, err)
	_, err = s.DeleteRepo(ctx, homedPath, homedText, t0)
	ok(t, err)
	is(t, s.MoveHomeRef(ctx, meta.HomeRefMove{Repo: homedText, Name: "b0", Old: commitA, Commit: commitB}), meta.ErrRepoDeleted)
	_, err = s.AddHomeRefs(ctx, homedText, "", map[string]string{"b3": commitA})
	is(t, err, meta.ErrRepoDeleted)
	is(t, s.AddHomeTips(ctx, homedText, "", tips), meta.ErrRepoDeleted)
	is(t, s.SetHomeGuards(ctx, homedText, "", meta.HomeGuards{}, meta.RepoAudit(meta.HomeGuardsRoute, meta.HomeGuardsReplaced, homedText, "", homeActor)), meta.ErrRepoDeleted)
	for range 2 {
		_, err := s.PurgeRepo(ctx, homedText, 2, "")
		ok(t, err)
	}
	wantHomeRefs(t, s, homedText, nil)
	wantTips(t, s, homedText, nil)
}
