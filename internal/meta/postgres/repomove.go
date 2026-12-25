package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

// moving runs fn after every write of a ref that is in flight, and before the next one: it takes the lock of the fence
// exclusively. The clock of the holds is the one of the database.
func (s *Store) moving(ctx context.Context, op, repo string, fn func(tx pgx.Tx) error) error {
	fence := func(ctx context.Context, tx pgx.Tx, repo string) error {
		if err := lockRepoIdentity(ctx, tx, lockKey(repo), false); err != nil {
			return err
		}
		return s.fenceLeader(ctx, tx, repo, "")
	}
	err := s.fencedBy(ctx, fence, fn, repo)
	for _, known := range []error{meta.ErrNotFound, meta.ErrMoveDiffers, meta.ErrHoldLost, meta.ErrLandsOpen, meta.ErrRefsMoved} {
		if errors.Is(err, known) {
			return err
		}
	}
	return opErr(op, err)
}

func (s *Store) StartMove(ctx context.Context, repo, home string) (meta.RepoMove, error) {
	var m meta.RepoMove
	err := s.moving(ctx, "start move", repo, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO repo_moves (repo, home) SELECT $1, $2 FROM repos WHERE 'native:' || path = $1 AND path = substr($1, 8) ON CONFLICT (repo) DO NOTHING`, repo, home); err != nil {
			return err
		}
		var until *time.Time
		err := tx.QueryRow(ctx, `SELECT home, started_at, hold_until FROM repo_moves WHERE repo = $1`, repo).Scan(&m.Home, &m.StartedAt, &until)
		if errors.Is(err, pgx.ErrNoRows) {
			return meta.ErrNotFound
		}
		if err == nil && m.Home != home {
			return meta.ErrMoveDiffers
		}
		if until != nil {
			m.HoldUntil = *until
		}
		return err
	})
	if err != nil {
		return meta.RepoMove{}, err
	}
	return m, nil
}

func (s *Store) HoldMove(ctx context.Context, repo, token string, d time.Duration) error {
	return s.moving(ctx, "hold move", repo, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE repo_moves SET hold_token = $2, hold_until = clock_timestamp() + $3 * interval '1 microsecond'
			WHERE repo = $1 AND (hold_token = $2 OR COALESCE(hold_until <= clock_timestamp(), true))`, repo, token, d.Microseconds())
		if err != nil || tag.RowsAffected() > 0 {
			return err
		}
		var found bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM repo_moves WHERE repo = $1)`, repo).Scan(&found); err != nil {
			return err
		}
		if !found {
			return meta.ErrNotFound
		}
		return meta.ErrHoldLost
	})
}

func (s *Store) SwitchHome(ctx context.Context, w meta.HomeSwitch, e meta.AuditEntry) error {
	names, commits := make([]string, len(w.Refs)), make([]string, len(w.Refs))
	generations := make([]int64, len(w.Refs))
	for i, r := range w.Refs {
		names[i], commits[i], generations[i] = r.Name, r.Commit, r.Generation
	}
	var guarded, accepted []string
	for name, commit := range w.Accepted {
		guarded, accepted = append(guarded, name), append(accepted, commit)
	}
	err := s.moving(ctx, "switch home", w.Repo, func(tx pgx.Tx) error {
		var held, idle, same bool
		if err := tx.QueryRow(ctx, `WITH given AS (SELECT * FROM unnest($4::text[], $5::text[], $6::bigint[])),
			stored AS (SELECT name, commit_sha, generation FROM refs WHERE repo = $1)
			SELECT EXISTS (SELECT 1 FROM repo_moves WHERE repo = $1 AND home = $2 AND hold_token = $3 AND hold_until > clock_timestamp()),
				NOT EXISTS (SELECT 1 FROM land_queue WHERE repo = $1 AND state <> 'done'),
				NOT EXISTS (TABLE stored EXCEPT TABLE given) AND NOT EXISTS (TABLE given EXCEPT TABLE stored)
					AND COALESCE((SELECT patterns FROM protected_refs WHERE repo = $1), '{}') = $7::text[]
					AND COALESCE((SELECT fixed FROM protected_refs WHERE repo = $1), '{}') = $8::text[]`,
			w.Repo, w.Home, w.Token, names, commits, generations, append([]string{}, w.Rules.Protected...), append([]string{}, w.Rules.Fixed...)).Scan(&held, &idle, &same); err != nil {
			return err
		}
		if !held || !idle || !same {
			return sqlcore.SwitchRefused(false, "", w.Home, held, idle)
		}
		for _, st := range []sqlcore.Stmt{
			{SQL: `UPDATE repos SET home = $2, home_guards = $3 WHERE path = substr($1, 8)`, Args: []any{w.Repo, w.Home, sqlcore.EncodeGuards(&w.Guards)}},
			{SQL: `INSERT INTO home_refs (repo, name, commit_sha) SELECT $1, * FROM unnest($2::text[], $3::text[])
				ON CONFLICT (repo, name) DO UPDATE SET commit_sha = EXCLUDED.commit_sha`, Args: []any{w.Repo, guarded, accepted}},
			{SQL: `DELETE FROM repo_moves WHERE repo = $1`, Args: []any{w.Repo}},
		} {
			if _, err := tx.Exec(ctx, st.SQL, st.Args...); err != nil {
				return err
			}
		}
		return insertAudit(ctx, tx, e)
	})
	var elsewhere *meta.HomeElsewhere
	if errors.As(err, &elsewhere) && elsewhere.Home == w.Home {
		return nil
	}
	return err
}

func (s *Store) AbandonMove(ctx context.Context, repo string) error {
	return s.moving(ctx, "abandon move", repo, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `DELETE FROM repo_moves WHERE repo = $1`, repo)
		return err
	})
}
