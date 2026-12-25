package postgres_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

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
	if _, err := s.StartMove(ctx, repo, "east", "", ""); err != nil {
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

// TestACloseLooksAtTheClockAfterItsLastWait covers a close that begins in the hold and gets the lock after its end, when
// people can write again.
func TestACloseLooksAtTheClockAfterItsLastWait(t *testing.T) {
	t.Parallel()
	s := &postgres.Store{Pool: pgtest.Pool(t, "")}
	const repo = "native:late_repo"
	ctx := newRaceRepo(t, s, "late_repo")
	_, err := s.StartMove(ctx, repo, "west", "sk_west", "")
	refs, refErr := s.Refs(ctx, repo)
	if err := errors.Join(err, refErr, s.HoldMove(ctx, repo, "run", time.Hour)); err != nil {
		t.Fatal(err)
	}
	late, err := s.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = late.Rollback(ctx) }()
	if _, err := late.Exec(ctx, `SELECT pg_advisory_xact_lock_shared(hashtextextended('motte-repo:late_repo', 0))`); err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() {
		closed <- s.CloseHome(ctx, meta.HomeClose{Repo: repo, Kid: "sk_west", Token: "run", Refs: refs}, meta.AuditEntry{ID: "e1", Repo: repo})
	}()
	doneOrBlocked(ctx, t, s, closed)
	if _, err := s.Pool.Exec(ctx, `UPDATE repo_moves SET hold_until = clock_timestamp()`); err != nil {
		t.Fatal(err)
	}
	if err := late.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-closed; !errors.Is(err, meta.ErrHoldLost) {
		t.Errorf("a close after the end of the hold = %v, want ErrHoldLost", err)
	}
}

type beforeQuery func(sql string)

func (f beforeQuery) TraceQueryStart(ctx context.Context, _ *pgx.Conn, q pgx.TraceQueryStartData) context.Context {
	f(q.SQL)
	return ctx
}

func (beforeQuery) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// TestADeleteBesideTheLastListLosesNoRule covers a delete and a purge just before the last read of the rules. An empty
// answer would open the repository with no protected branch.
func TestADeleteBesideTheLastListLosesNoRule(t *testing.T) {
	t.Parallel()
	pool := pgtest.Pool(t, "")
	s := &postgres.Store{Pool: pool}
	const path, repo = "gone_repo", "native:gone_repo"
	ctx := newRaceRepo(t, s, path)
	later := time.Now().Add(time.Hour)
	_, err := s.StartMove(ctx, repo, "west", "sk_west", "")
	refs, refErr := s.Refs(ctx, repo)
	if err := errors.Join(err, refErr, s.SetProtectedRefs(ctx, repo, []string{"main"}, later), s.HoldMove(ctx, repo, "run", time.Hour),
		s.CloseHome(ctx, meta.HomeClose{Repo: repo, Kid: "sk_west", Token: "run", Refs: refs}, meta.AuditEntry{ID: "e1", Repo: repo})); err != nil {
		t.Fatal(err)
	}
	cfg, reads := pool.Config(), 0
	cfg.ConnConfig.Tracer = beforeQuery(func(sql string) {
		if !strings.Contains(sql, "protected_refs") {
			return
		}
		if reads++; reads == 2 {
			_, err := s.DeleteRepo(ctx, path, repo, later)
			_, purgeErr := s.PurgeRepo(ctx, repo, 100, "")
			if err := errors.Join(err, purgeErr); err != nil {
				t.Error(err)
			}
		}
	})
	watched, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer watched.Close()
	if got, err := (&postgres.Store{Pool: watched}).ClosedHome(ctx, repo, "sk_west"); !errors.Is(err, meta.ErrRepoDeleted) || reads != 2 {
		t.Errorf("last list beside a delete = %+v, %v after %d reads of the rules, want ErrRepoDeleted after 2", got, err, reads)
	}
}
