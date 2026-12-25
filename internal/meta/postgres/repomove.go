package postgres

import (
	"context"
	"errors"
	"fmt"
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
	for _, known := range []error{meta.ErrNotFound, meta.ErrMoveDiffers, meta.ErrHoldLost, meta.ErrLandsOpen, meta.ErrRefsMoved, meta.ErrStepLost, meta.ErrStepRuns, meta.ErrHomeChanged} {
		if errors.Is(err, known) {
			return err
		}
	}
	return opErr(op, err)
}

func (s *Store) StartMove(ctx context.Context, repo, home, kid, closedID string) (meta.RepoMove, error) {
	var m meta.RepoMove
	err := s.moving(ctx, "start move", repo, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO repo_moves (repo, home, kid, closed_id) SELECT $1, $2, NULLIF($3, ''), NULLIF($4, '') FROM repos WHERE 'native:' || path = $1 AND path = substr($1, 8) ON CONFLICT (repo) DO NOTHING`, repo, home, kid, closedID); err != nil {
			return err
		}
		var err error
		if m, err = readMove(ctx, tx, repo); err == nil && (m.Home != home || m.Kid != kid || m.ClosedID != closedID) {
			err = meta.ErrMoveDiffers
		}
		return err
	})
	if err != nil {
		return meta.RepoMove{}, err
	}
	return m, nil
}

func readMove(ctx context.Context, tx pgx.Tx, repo string) (m meta.RepoMove, err error) {
	var held, step *time.Time
	err = tx.QueryRow(ctx, `SELECT home, COALESCE(kid, ''), COALESCE(closed_id, ''), started_at, hold_until, step_until FROM repo_moves WHERE repo = $1`, repo).Scan(&m.Home, &m.Kid, &m.ClosedID, &m.StartedAt, &held, &step)
	if errors.Is(err, pgx.ErrNoRows) {
		err = meta.ErrNotFound
	}
	if held != nil {
		m.HoldUntil = *held
	}
	if step != nil {
		m.StepUntil = *step
	}
	return m, err
}

func (s *Store) Move(ctx context.Context, repo string) (m meta.RepoMove, err error) {
	err = s.moving(ctx, "read move", repo, func(tx pgx.Tx) (err error) {
		m, err = readMove(ctx, tx, repo)
		return err
	})
	return m, err
}

// stepEnd is null for the end of a step that frees the move.
func stepEnd(s meta.MoveStep) *time.Time {
	if s.Until.IsZero() {
		return nil
	}
	return &s.Until
}

func (s *Store) TakeMove(ctx context.Context, repo string, step meta.MoveStep) (m meta.RepoMove, err error) {
	runs := false
	err = s.moving(ctx, "take move", repo, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE repo_moves SET step = $2, step_until = $4 WHERE repo = $1 AND COALESCE(step_until <= $3, true)`, repo, step.Name, step.Now, stepEnd(step))
		if err != nil {
			return err
		}
		runs = tag.RowsAffected() == 0
		m, err = readMove(ctx, tx, repo)
		return err
	})
	if err == nil && runs {
		err = meta.ErrStepRuns
	}
	return m, err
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

func (s *Store) MovedRefs(ctx context.Context, repo string) (map[string]meta.MovedRef, error) {
	rows, err := s.Pool.Query(ctx, `SELECT name, commit_sha, next_sha IS NOT NULL, COALESCE(next_sha, '') FROM repo_move_refs WHERE repo = $1`, repo)
	if err != nil {
		return nil, fmt.Errorf("postgres: list moved refs: %w", err)
	}
	out := map[string]meta.MovedRef{}
	var r meta.MovedRef
	if _, err := pgx.ForEachRow(rows, []any{&r.Name, &r.Commit, &r.Pending, &r.Next}, func() error { out[r.Name] = r; return nil }); err != nil {
		return nil, fmt.Errorf("postgres: list moved refs: %w", err)
	}
	return out, nil
}

func (s *Store) PutMovedRefs(ctx context.Context, repo string, step meta.MoveStep, refs []meta.MovedRef) error {
	return s.moving(ctx, "put moved refs", repo, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE repo_moves SET step_until = $4 WHERE repo = $1 AND step = $2 AND step_until > $3`, repo, step.Name, step.Now, stepEnd(step))
		if err == nil && tag.RowsAffected() == 0 {
			err = meta.ErrStepLost
		}
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO repo_move_refs (repo, name, commit_sha, next_sha)
			SELECT $1, value->>0, value->>1, value->>2 FROM jsonb_array_elements($2::jsonb)
			ON CONFLICT (repo, name) DO UPDATE SET commit_sha = EXCLUDED.commit_sha, next_sha = EXCLUDED.next_sha`, repo, sqlcore.EncodeMovedRefs(refs))
		return err
	})
}

func (s *Store) SwitchHome(ctx context.Context, w meta.HomeSwitch, e meta.AuditEntry) error {
	names, commits, generations := refColumns(w.Refs)
	var guarded, accepted []string
	for name, commit := range w.Accepted {
		guarded, accepted = append(guarded, name), append(accepted, commit)
	}
	err := s.moving(ctx, "switch home", w.Repo, func(tx pgx.Tx) error {
		var held, step, idle, same, current bool
		if err := tx.QueryRow(ctx, `WITH given AS (SELECT * FROM unnest($4::text[], $5::text[], $6::bigint[])),
			stored AS (SELECT name, commit_sha, generation FROM refs WHERE repo = $1)
			SELECT EXISTS (SELECT 1 FROM repo_moves WHERE repo = $1 AND home = $2 AND kid IS NULL AND COALESCE(closed_id, '') = $12 AND hold_token = $3 AND hold_until > clock_timestamp()),
				EXISTS (SELECT 1 FROM repo_moves WHERE repo = $1 AND step = $9 AND step_until > $10),
				NOT EXISTS (SELECT 1 FROM land_queue WHERE repo = $1 AND state <> 'done'),
				NOT EXISTS (TABLE stored EXCEPT TABLE given) AND NOT EXISTS (TABLE given EXCEPT TABLE stored)
					AND COALESCE((SELECT patterns FROM protected_refs WHERE repo = $1), '{}') = $7::text[]
					AND COALESCE((SELECT fixed FROM protected_refs WHERE repo = $1), '{}') = $8::text[],
				EXISTS (SELECT 1 FROM repos WHERE path = substr($1, 8) AND COALESCE(home_id, '') = $11)`,
			w.Repo, w.Home, w.Token, names, commits, generations, append([]string{}, w.Rules.Protected...), append([]string{}, w.Rules.Fixed...), w.Step.Name, w.Step.Now, w.HomeID, w.ClosedID).Scan(&held, &step, &idle, &same, &current); err != nil {
			return err
		}
		if !current || !step || !held || !idle || !same {
			return sqlcore.SwitchRefused(false, "", w.Home, step, held, idle, current)
		}
		for _, st := range []sqlcore.Stmt{
			{SQL: `UPDATE repos SET home = $2, home_guards = $3, home_id = $4, home_opening = $5 WHERE path = substr($1, 8)`, Args: []any{w.Repo, w.Home, sqlcore.SwitchGuards(w), meta.NewHomeID(), sqlcore.EncodeOpening(w)}},
			{SQL: `INSERT INTO home_refs (repo, name, commit_sha) SELECT $1, * FROM unnest($2::text[], $3::text[])
				ON CONFLICT (repo, name) DO UPDATE SET commit_sha = EXCLUDED.commit_sha`, Args: []any{w.Repo, guarded, accepted}},
			{SQL: `WITH refs AS (DELETE FROM repo_move_refs WHERE repo = $1) DELETE FROM repo_moves WHERE repo = $1`, Args: []any{w.Repo}},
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

func (s *Store) AbandonMove(ctx context.Context, repo string, step meta.MoveStep) error {
	return s.moving(ctx, "abandon move", repo, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `DELETE FROM repo_moves WHERE repo = $1 AND step = $2 AND step_until > $3`, repo, step.Name, step.Now)
		if err == nil && tag.RowsAffected() == 0 {
			return meta.ErrStepLost
		}
		if err == nil {
			_, err = tx.Exec(ctx, `DELETE FROM repo_move_refs WHERE repo = $1`, repo)
		}
		return err
	})
}
