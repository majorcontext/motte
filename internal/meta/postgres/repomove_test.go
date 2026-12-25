package postgres_test

import (
	"errors"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/meta/postgres"
	"go.majorcontext.com/motte/internal/pgtest"
	"go.majorcontext.com/motte/meta"
)

// TestASwitchSeesAWriteThatCommitsAfterAHigherGeneration covers a write that the count of the refs and their highest
// generation do not show: it took its generation before the list was read, and committed after it.
func TestASwitchSeesAWriteThatCommitsAfterAHigherGeneration(t *testing.T) {
	t.Parallel()
	s := &postgres.Store{Pool: pgtest.Pool(t, "")}
	const repo = "native:late_repo"
	ctx := newRaceRepo(t, s, "late_repo")
	if _, err := s.StartMove(ctx, repo, "east"); err != nil {
		t.Fatal(err)
	}
	late, err := s.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = late.Rollback(ctx) }()
	if err := s.FenceTx(ctx, late, repo); err != nil {
		t.Fatal(err)
	}
	if _, err := late.Exec(ctx, `UPDATE refs SET commit_sha = $2, generation = nextval('ref_generation') WHERE repo = $1 AND name = 'main'`, repo, sha2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MergeRef(ctx, repo, "other", 0, sha1); err != nil {
		t.Fatal(err)
	}
	refs, err := s.Refs(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	held := make(chan error, 1)
	go func() { held <- s.HoldMove(ctx, repo, "run", time.Hour) }()
	doneOrBlocked(ctx, t, s, held)
	if len(held) != 0 {
		t.Error("the hold began while a write that passed the check before it is open")
	}
	if err := errors.Join(late.Commit(ctx), <-held); err != nil {
		t.Fatal(err)
	}
	now, err := s.Refs(ctx, repo)
	if err != nil || len(now) != len(refs) || now[1] != refs[1] || now[0].Generation > now[1].Generation {
		t.Fatalf("refs = %+v, %v, want only an older generation than the newest to differ from %+v", now, err, refs)
	}
	step := meta.MoveStep{Name: "step", Now: time.Now(), Until: time.Now().Add(time.Hour)}
	if _, err := s.TakeMove(ctx, repo, step); err != nil {
		t.Fatal(err)
	}
	w := meta.HomeSwitch{Repo: repo, Home: "east", Token: "run", Step: step, Refs: refs}
	if err := s.SwitchHome(ctx, w, meta.AuditEntry{ID: "e1", Repo: repo}); !errors.Is(err, meta.ErrRefsMoved) {
		t.Errorf("a switch with the older list = %v, want ErrRefsMoved", err)
	}
	w.Refs = now
	if err := s.SwitchHome(ctx, w, meta.AuditEntry{ID: "e1", Repo: repo}); err != nil {
		t.Error(err)
	}
}
