package postgres_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/meta/postgres"
	"go.majorcontext.com/motte/internal/pgtest"
	"go.majorcontext.com/motte/meta"
)

const (
	racePath = "race_repo"
	sha1     = "1111111111111111111111111111111111111111"
	sha2     = "2222222222222222222222222222222222222222"
)

type fencePausing struct{ *postgres.Store }

func (f *fencePausing) Pause(string) (<-chan struct{}, func()) {
	reached, gate := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f.SetFenceHook(func() {
		once.Do(func() {
			close(reached)
			<-gate
		})
	})
	return reached, func() { close(gate) }
}

func newRaceRepo(t *testing.T, s *postgres.Store, path string) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	if err := s.CreateRepo(ctx, meta.Repo{Path: path, Name: "n", Owner: "o"}, "native:"+path, sha1); err != nil {
		t.Fatal(err)
	}
	return ctx
}

func TestFencedWritesRacingDeleteRepo(t *testing.T) {
	t.Parallel()
	s := &postgres.Store{Pool: pgtest.Pool(t, "")}
	t.Run("a fenced write that began before DeleteRepo fails when it commits after it", func(t *testing.T) { writeBeganBeforeDelete(t, s) })
	now := time.Unix(1_700_000_000, 0)
	t.Run("a flush that read no workspace writes nothing after a claim, delete and cleanup", func(t *testing.T) { flushResumesAfterCleanup(t, s) })
	t.Run("a create that read no repo and no tombstone cannot insert after a create, delete and cleanup", func(t *testing.T) { createResumesAfterCleanup(t, s) })
	t.Run("a manifest swap that read no repo cannot write after a create, delete and cleanup", func(t *testing.T) { manifestResumesAfterCleanup(t, s) })
	t.Run("a subscription update that read repo A finds it moved to B before A is deleted", func(t *testing.T) { updateSeesMove(t, s) })
	for _, c := range racedWrites(now) {
		t.Run(c.name, func(t *testing.T) { writeRacesDelete(t, s, c, now) })
	}
}

func writeBeganBeforeDelete(t *testing.T, s *postgres.Store) {
	const path = "began_repo"
	rt := "native:" + path
	ctx := newRaceRepo(t, s, path)
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if err := s.FenceTx(ctx, tx, rt); err != nil {
		t.Fatalf("fence before the tombstone = %v", err)
	}
	deleted := make(chan error, 1)
	go func() {
		_, err := s.DeleteRepo(ctx, path, rt, time.Unix(1_700_000_000, 0))
		deleted <- err
	}()
	for waiting := false; !waiting; {
		select {
		case err := <-deleted:
			t.Fatalf("DeleteRepo ended while a fenced write held the repo row: %v", err)
		default:
		}
		if err := s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND wait_event = 'advisory')`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-deleted; err != nil {
		t.Fatalf("DeleteRepo after the write committed = %v", err)
	}
	late, err := s.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = late.Rollback(context.WithoutCancel(ctx)) }()
	if err := s.FenceTx(ctx, late, rt); !errors.Is(err, meta.ErrRepoDeleted) {
		t.Fatalf("fence after the tombstone = %v, want ErrRepoDeleted", err)
	}
}

type racedWrite struct {
	name  string
	seed  func(s *postgres.Store, ctx context.Context, rt string) error
	write func(s *postgres.Store, ctx context.Context, rt string) error
	query string
}

func racedWrites(now time.Time) []racedWrite {
	return []racedWrite{
		{"claim", func(*postgres.Store, context.Context, string) error { return nil },
			func(s *postgres.Store, ctx context.Context, rt string) error {
				_, err := s.Claim(ctx, "ws-race", 1, "o1", rt)
				return err
			},
			`SELECT count(*) FROM workspaces WHERE repo = $1`},
		{"manifest swap", func(s *postgres.Store, ctx context.Context, rt string) error {
			_, err := s.SwapManifest(ctx, rt, 0, []byte("a"))
			return err
		},
			func(s *postgres.Store, ctx context.Context, rt string) error {
				_, err := s.SwapManifest(ctx, rt, 1, []byte("b"))
				return err
			},
			`SELECT count(*) FROM pack_manifests WHERE repo = $1 AND generation = 2`},
		{"small commit", func(s *postgres.Store, ctx context.Context, rt string) error {
			_, err := s.Claim(ctx, "ws-small", 1, "o1", rt)
			return err
		},
			func(s *postgres.Store, ctx context.Context, rt string) error {
				c := smallSteps(now)[0].c
				c.Workspace, c.Repo = "ws-small", rt
				_, err := s.CommitSmall(ctx, c)
				return err
			},
			`SELECT count(*) FROM small_bodies WHERE repo = $1`},
		{"ref update", func(*postgres.Store, context.Context, string) error { return nil },
			func(s *postgres.Store, ctx context.Context, rt string) error {
				_, err := s.UpdateRef(ctx, rt, "main", sha1, sha2, meta.WriterMerge, nil)
				return err
			},
			`SELECT count(*) FROM refs WHERE repo = $1 AND name = 'main' AND commit_sha = '` + sha2 + `'`},
		{"lease renewal", func(s *postgres.Store, ctx context.Context, rt string) error {
			_, err := s.AcquireLandLease(ctx, rt, "main", "o", now, now.Add(time.Minute))
			return err
		}, func(s *postgres.Store, ctx context.Context, rt string) error {
			_, err := s.AcquireLandLease(ctx, rt, "main", "o", now.Add(time.Second), now.Add(time.Hour))
			return err
		}, `SELECT count(*) FROM land_leases WHERE repo = $1 AND lease_until > '` + now.Add(time.Minute).Format(time.RFC3339) + `'`},
	}
}

func writeRacesDelete(t *testing.T, s *postgres.Store, c racedWrite, now time.Time) {
	path := racePath + "_" + strings.ReplaceAll(c.name, " ", "_")
	rt := "native:" + path
	ctx := newRaceRepo(t, s, path)
	if err := c.seed(s, ctx, rt); err != nil {
		t.Fatal(err)
	}
	var g errgroup.Group
	var writeErr error
	g.Go(func() error { writeErr = c.write(s, ctx, rt); return nil })
	g.Go(func() error { _, err := s.DeleteRepo(ctx, path, rt, now); return err })
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}
	var rows int
	if err := s.Pool.QueryRow(ctx, c.query, rt).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	switch {
	case writeErr == nil && rows != 1:
		t.Errorf("the write succeeded and left %d rows, want 1", rows)
	case errors.Is(writeErr, meta.ErrRepoDeleted) && rows != 0:
		t.Errorf("the write answered ErrRepoDeleted and left %d rows, want 0", rows)
	case writeErr != nil && !errors.Is(writeErr, meta.ErrRepoDeleted):
		t.Errorf("write = %v, want nil or ErrRepoDeleted", writeErr)
	}
	if _, err := s.Repo(ctx, path); !errors.Is(err, meta.ErrRepoDeleted) {
		t.Errorf("Repo after DeleteRepo = %v, want ErrRepoDeleted", err)
	}
}

func flushResumesAfterCleanup(t *testing.T, s *postgres.Store) {
	const path = "flush_repo"
	rt := "native:" + path
	ctx := newRaceRepo(t, s, path)
	reached, gate := make(chan struct{}), make(chan struct{})
	s.SetAfterReadHook(func() {
		s.SetAfterReadHook(nil)
		close(reached)
		<-gate
	})
	flushed := make(chan error, 1)
	go func() { flushed <- s.Flush(ctx, "ws-flush", 1, 1, "", "abcdef0123456789", sha1) }()
	<-reached
	if _, err := s.Claim(ctx, "ws-flush", 1, "o1", rt); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeleteRepo(ctx, path, rt, time.Unix(1_700_000_000, 0)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PurgeRepo(ctx, rt, 100, ""); err != nil {
		t.Fatal(err)
	}
	close(gate)
	if err := <-flushed; err == nil {
		t.Error("flush after the cleanup succeeded")
	}
	var op, snapshot string
	if err := s.Pool.QueryRow(ctx, `SELECT op, snapshot FROM workspaces WHERE id = 'ws-flush'`).Scan(&op, &snapshot); err != nil {
		t.Fatal(err)
	}
	if op != "" || snapshot != "" {
		t.Errorf("scrubbed workspace holds op %q and snapshot %q, want none", op, snapshot)
	}
}

func createResumesAfterCleanup(t *testing.T, s *postgres.Store) {
	resumesAfterCleanup(t, s, "create_repo", func(ctx context.Context, path, rt string) error {
		return s.CreateRepo(ctx, meta.Repo{Path: path, Name: "n", Owner: "o"}, rt, sha1)
	}, `SELECT EXISTS (SELECT 1 FROM repos WHERE path = $1) AND EXISTS (SELECT 1 FROM repo_deletions WHERE repo = $2)`)
}

func manifestResumesAfterCleanup(t *testing.T, s *postgres.Store) {
	resumesAfterCleanup(t, s, "manifest_repo", func(ctx context.Context, _, rt string) error {
		_, err := s.SwapManifest(ctx, rt, 0, []byte("late"))
		return err
	}, `SELECT $1::text <> '' AND EXISTS (SELECT 1 FROM pack_manifests WHERE repo = $2)`)
}

// resumesAfterCleanup pauses first after its fence read no row and no tombstone, runs a create, a delete and a purge of
// the same path, lets first go on, and requires that bad is false.
func resumesAfterCleanup(t *testing.T, s *postgres.Store, path string, first func(ctx context.Context, path, rt string) error, bad string) {
	rt := "native:" + path
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	reached, gate := make(chan struct{}), make(chan struct{})
	s.SetAfterFenceHook(func() {
		s.SetAfterFenceHook(nil)
		close(reached)
		<-gate
	})
	firstDone := make(chan error, 1)
	go func() { firstDone <- first(ctx, path, rt) }()
	<-reached
	cleaned := make(chan error, 1)
	go func() {
		err := s.CreateRepo(ctx, meta.Repo{Path: path, Name: "n", Owner: "o"}, rt, sha1)
		if err == nil || errors.Is(err, meta.ErrExists) {
			if _, err = s.DeleteRepo(ctx, path, rt, time.Unix(1_700_000_000, 0)); err == nil {
				_, err = s.PurgeRepo(ctx, rt, 100, "")
			}
		}
		cleaned <- err
	}()
	doneOrBlocked(ctx, t, s, cleaned)
	close(gate)
	if err := <-firstDone; err != nil {
		t.Logf("first write = %v", err)
	}
	if err := <-cleaned; err != nil {
		t.Fatal(err)
	}
	var violated bool
	if err := s.Pool.QueryRow(ctx, bad, path, rt).Scan(&violated); err != nil {
		t.Fatal(err)
	}
	if violated {
		t.Error("a row of the repository outlived its delete")
	}
}

// doneOrBlocked returns when done has a result, which it leaves there, or when a statement waits for an advisory lock.
func doneOrBlocked(ctx context.Context, t *testing.T, s *postgres.Store, done chan error) {
	t.Helper()
	for waiting := false; !waiting; {
		select {
		case err := <-done:
			done <- err
			waiting = true
		default:
			if err := s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND wait_event = 'advisory')`).Scan(&waiting); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestFixingARefWaitsForAMoveThatReadTheOldList has no other guard on an upstream repository, which no row describes.
func TestFixingARefWaitsForAMoveThatReadTheOldList(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	s := &postgres.Store{Pool: pgtest.Pool(t, "")}
	for _, repo := range []string{"gh:acme/app", "native:fix_repo"} {
		first, err := s.MergeRef(ctx, repo, "v1", 0, sha1)
		if err != nil {
			t.Fatal(err)
		}
		reached, gate := make(chan struct{}), make(chan struct{})
		s.SetAfterFenceHook(func() {
			s.SetAfterFenceHook(nil)
			close(reached)
			<-gate
		})
		moved, fixed := make(chan error, 1), make(chan error, 1)
		go func() {
			_, err := s.MergeRef(ctx, repo, "v1", first.Generation, sha2)
			moved <- err
		}()
		<-reached
		go func() { fixed <- s.SetFixedRefs(ctx, repo, []string{"v*"}, meta.AuditEntry{ID: repo, Repo: repo}) }()
		doneOrBlocked(ctx, t, s, fixed)
		if len(fixed) != 0 {
			t.Errorf("%s: the list is stored while a move that did not read it is open", repo)
		}
		close(gate)
		if err := errors.Join(<-moved, <-fixed); err != nil {
			t.Fatal(err)
		}
		cur, err := s.Ref(ctx, repo, "v1")
		if err != nil || cur.Commit != sha2 {
			t.Fatalf("%s: v1 = %+v, %v, want the open move done", repo, cur, err)
		}
		if _, err := s.MergeRef(ctx, repo, "v1", cur.Generation, sha1); !errors.Is(err, meta.ErrRefFixed) {
			t.Errorf("%s: a move after the list = %v, want ErrRefFixed", repo, err)
		}
	}
}

func updateSeesMove(t *testing.T, s *postgres.Store) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	const a, b = "sub_a", "sub_b"
	for _, p := range []string{a, b} {
		if err := s.CreateRepo(ctx, meta.Repo{Path: p, Name: "n", Owner: "o"}, "native:"+p, sha1); err != nil {
			t.Fatal(err)
		}
	}
	sub := meta.Subscription{ID: "move-sub", URL: "https://example.test/h", Secret: "s", Repo: "native:" + a}
	if _, err := s.CreateSubscription(ctx, sub); err != nil {
		t.Fatal(err)
	}
	reached, gate := make(chan struct{}), make(chan struct{})
	s.SetAfterReadHook(func() {
		s.SetAfterReadHook(nil)
		close(reached)
		<-gate
	})
	done := make(chan error, 1)
	go func() {
		moved := sub
		moved.Repo = ""
		_, err := s.UpdateSubscription(ctx, moved)
		done <- err
	}()
	<-reached
	sub.Repo = "native:" + b
	if _, err := s.UpdateSubscription(ctx, sub); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeleteRepo(ctx, a, "native:"+a, time.Unix(1_700_000_000, 0)); err != nil {
		t.Fatal(err)
	}
	close(gate)
	if err := <-done; err != nil {
		t.Errorf("update of a subscription that moved to a live repo = %v, want nil", err)
	}
}
