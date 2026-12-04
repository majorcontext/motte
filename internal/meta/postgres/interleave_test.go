package postgres_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/majorcontext/motte/internal/meta/metatest"
	"github.com/majorcontext/motte/internal/meta/postgres"
	"github.com/majorcontext/motte/internal/pgtest"
	"github.com/majorcontext/motte/meta"
)

const (
	racePath = "race_repo"
	raceText = "native:" + racePath
	sha1     = "1111111111111111111111111111111111111111"
	sha2     = "2222222222222222222222222222222222222222"
)

func TestInterleaving(t *testing.T) {
	t.Parallel()
	metatest.RunInterleaving(t, func(t *testing.T) (meta.Store, metatest.Pause) {
		s := &postgres.Store{Pool: pgtest.Pool(t, "")}
		return s, func(string) (<-chan struct{}, func()) {
			reached, gate := make(chan struct{}), make(chan struct{})
			var once sync.Once
			s.SetFenceHook(func() {
				once.Do(func() {
					close(reached)
					<-gate
				})
			})
			return reached, func() { close(gate) }
		}
	})
}

func newRaceRepo(t *testing.T) (*postgres.Store, context.Context) {
	t.Helper()
	s := &postgres.Store{Pool: pgtest.Pool(t, "")}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	if err := s.CreateRepo(ctx, meta.Repo{Path: racePath, Name: "n", Owner: "o"}, raceText, sha1); err != nil {
		t.Fatal(err)
	}
	return s, ctx
}

func TestAFencedWriteThatBeganBeforeDeleteRepoFailsWhenItCommitsAfterIt(t *testing.T) {
	t.Parallel()
	s, ctx := newRaceRepo(t)
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if err := s.FenceTx(ctx, tx, raceText); err != nil {
		t.Fatalf("fence before the tombstone = %v", err)
	}
	deleted := make(chan error, 1)
	go func() {
		_, err := s.DeleteRepo(ctx, racePath, raceText, time.Unix(1_700_000_000, 0))
		deleted <- err
	}()
	for waiting := false; !waiting; {
		select {
		case err := <-deleted:
			t.Fatalf("DeleteRepo ended while a fenced write held the repo row: %v", err)
		default:
		}
		if err := s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE 'DELETE FROM repos%')`).Scan(&waiting); err != nil {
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
	if err := s.FenceTx(ctx, late, raceText); !errors.Is(err, meta.ErrRepoDeleted) {
		t.Fatalf("fence after the tombstone = %v, want ErrRepoDeleted", err)
	}
}

func TestFencedWritesRacingDeleteRepoEitherCommitBeforeItOrFail(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_700_000_000, 0)
	for _, c := range []struct {
		name  string
		seed  func(*postgres.Store, context.Context) error
		write func(*postgres.Store, context.Context) error
		query string
	}{
		{"claim", func(*postgres.Store, context.Context) error { return nil },
			func(s *postgres.Store, ctx context.Context) error {
				_, err := s.Claim(ctx, "ws-race", 1, "o1", raceText)
				return err
			},
			`SELECT count(*) FROM workspaces WHERE id = 'ws-race'`},
		{"manifest swap", func(s *postgres.Store, ctx context.Context) error {
			_, err := s.SwapManifest(ctx, raceText, 0, []byte("a"))
			return err
		},
			func(s *postgres.Store, ctx context.Context) error {
				_, err := s.SwapManifest(ctx, raceText, 1, []byte("b"))
				return err
			},
			`SELECT count(*) FROM pack_manifests WHERE repo = '` + raceText + `' AND generation = 2`},
		{"ref update", func(*postgres.Store, context.Context) error { return nil },
			func(s *postgres.Store, ctx context.Context) error {
				_, err := s.UpdateRef(ctx, raceText, "main", sha1, sha2, meta.WriterMerge)
				return err
			},
			`SELECT count(*) FROM refs WHERE repo = '` + raceText + `' AND name = 'main' AND commit_sha = '` + sha2 + `'`},
		{"lease renewal", func(s *postgres.Store, ctx context.Context) error {
			_, err := s.AcquireLandLease(ctx, raceText, "main", "o", now, now.Add(time.Minute))
			return err
		}, func(s *postgres.Store, ctx context.Context) error {
			_, err := s.AcquireLandLease(ctx, raceText, "main", "o", now.Add(time.Second), now.Add(time.Hour))
			return err
		}, `SELECT count(*) FROM land_leases WHERE repo = '` + raceText + `' AND lease_until > '` + now.Add(time.Minute).Format(time.RFC3339) + `'`},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s, ctx := newRaceRepo(t)
			if err := c.seed(s, ctx); err != nil {
				t.Fatal(err)
			}
			var g errgroup.Group
			var writeErr error
			g.Go(func() error { writeErr = c.write(s, ctx); return nil })
			g.Go(func() error { _, err := s.DeleteRepo(ctx, racePath, raceText, now); return err })
			if err := g.Wait(); err != nil {
				t.Fatal(err)
			}
			var rows int
			if err := s.Pool.QueryRow(ctx, c.query).Scan(&rows); err != nil {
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
			if _, err := s.Repo(ctx, racePath); !errors.Is(err, meta.ErrRepoDeleted) {
				t.Errorf("Repo after DeleteRepo = %v, want ErrRepoDeleted", err)
			}
		})
	}
}
