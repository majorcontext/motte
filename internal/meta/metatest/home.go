package metatest

import (
	"errors"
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

func homedRefusals(t *testing.T, s meta.Store) {
	createHomed(t, s)
	_, err := s.Claim(ctx, "ws1", 1, "o1", homedText)
	ok(t, err)
	_, err = s.SwapOpHeads(ctx, "ws1", 1, homedText, 0, []string{opA})
	ok(t, err)
	ok(t, s.Report(ctx, "ws1", 1, homedText, 1, "", opA, commitA))
	ok(t, s.Flush(ctx, "ws1", 1, 2, opA, opB, commitB))
	ok(t, acquire(s, homedText, "main", "leader", t0, t0.Add(time.Minute)))
	update := func(old, new string) func() error {
		return func() error {
			_, err := s.UpdateRef(ctx, homedText, "main", old, new, meta.WriterImport, nil)
			return err
		}
	}
	for name, fn := range map[string]func() error{
		"ref":              func() error { _, err := s.Ref(ctx, homedText, "main"); return err },
		"refs":             func() error { _, err := s.Refs(ctx, homedText); return err },
		"create ref":       func() error { _, err := s.SwapRef(ctx, "ws1", 1, homedText, "main", 0, commitA); return err },
		"swap ref":         func() error { _, err := s.SwapRef(ctx, "ws1", 1, homedText, "main", 1, commitA); return err },
		"delete ref":       func() error { return s.DeleteRef(ctx, "ws1", 1, homedText, "main", 1) },
		"merge create ref": func() error { _, err := s.MergeRef(ctx, homedText, "main", 0, commitA); return err },
		"merge ref":        func() error { _, err := s.MergeRef(ctx, homedText, "main", 1, commitA); return err },
		"merge delete ref": func() error { return s.MergeDeleteRef(ctx, homedText, "main", 1, meta.WriterMerge, nil) },
		"update create":    update("", commitA),
		"update":           update(commitA, commitB),
		"update delete":    update(commitA, ""),
		"protected refs":   func() error { return s.SetProtectedRefs(ctx, homedText, []string{"main"}) },
		"enqueue land": func() error {
			_, err := s.EnqueueLand(ctx, meta.LandRequest{ID: "l1", Repo: homedText, Ref: "main", Base: commitA, Head: commitB, Kind: meta.WriterMerge}, t0)
			return err
		},
		"land ref": func() error {
			_, err := s.LandRef(ctx, meta.LandMove{Repo: homedText, Ref: "main", Old: commitA, New: commitB, Kind: meta.WriterMerge}, "leader", t0)
			return err
		},
	} {
		var elsewhere *meta.HomeElsewhere
		if err := fn(); !errors.As(err, &elsewhere) || elsewhere.Home != "east" {
			t.Errorf("%s = %v, want HomeElsewhere of east", name, err)
		}
	}
	if n := eventCount(t, s); n != 1 {
		t.Errorf("%d events after the refused writes, want 1", n)
	}
	if patterns, err := s.ProtectedRefs(ctx, homedText); err != nil || len(patterns) != 0 {
		t.Errorf("protected refs = %v, %v", patterns, err)
	}
	if pending, err := s.LandPending(ctx); err != nil || len(pending) != 0 {
		t.Errorf("pending lands = %v, %v", pending, err)
	}
}
