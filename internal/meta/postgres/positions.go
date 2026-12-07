package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/majorcontext/motte/internal/meta/sqlcore"
	"github.com/majorcontext/motte/meta"
)

// numberingBase is the CTE b with the position that the first new row follows. It has no row when the top of the ref is
// not After ($3), or, for an empty After, when the ref has rows.
func numberingBase(after string) string {
	if after == "" {
		return `b AS (SELECT 0::bigint AS n WHERE NOT EXISTS (SELECT 1 FROM commit_positions WHERE repo = $1 AND ref = $2) AND $3::text = '')`
	}
	return `b AS (SELECT n FROM commit_positions WHERE repo = $1 AND ref = $2 AND sha = $3
		AND n = (SELECT MAX(n) FROM commit_positions WHERE repo = $1 AND ref = $2))`
}

// applyNumbering writes the positions of num in the transaction of a ref write that just moved the ref to newSha,
// and sets the position of its event.
func applyNumbering(ctx context.Context, tx pgx.Tx, repo, ref, newSha string, partition int, seq int64, num meta.Numbering) error {
	if num.Branch != nil {
		if _, err := tx.Exec(ctx, `INSERT INTO position_branches (repo, ref, from_ref, from_n) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`, repo, ref, num.Branch.Ref, num.Branch.N); err != nil {
			return err
		}
	}
	if num.Size() == 0 {
		return nil
	}
	var inserted int64
	if num.Stage == "" {
		tag, err := tx.Exec(ctx, `WITH `+numberingBase(num.After)+`
			INSERT INTO commit_positions (repo, ref, n, sha)
			SELECT $1, $2, b.n + j.i, j.sha FROM b, unnest($4::text[]) WITH ORDINALITY AS j(sha, i)`, repo, ref, num.After, num.Shas)
		if err != nil {
			return err
		}
		inserted = tag.RowsAffected()
	} else {
		tag, err := tx.Exec(ctx, `WITH `+numberingBase(num.After)+`
			INSERT INTO commit_positions (repo, ref, n, sha)
			SELECT $1, $2, b.n + st.i, st.sha FROM b, commit_positions_stage st
			WHERE st.repo = $1 AND st.ref = $2 AND st.stage = $4
			AND (SELECT count(*) FROM commit_positions_stage WHERE repo = $1 AND ref = $2 AND stage = $4) = $5`, repo, ref, num.After, num.Stage, num.Count)
		if err != nil {
			return err
		}
		if inserted = tag.RowsAffected(); inserted > 0 {
			if _, err := tx.Exec(ctx, `DELETE FROM commit_positions_stage WHERE repo = $1 AND ref = $2 AND stage = $3`, repo, ref, num.Stage); err != nil {
				return err
			}
		}
	}
	if inserted == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, `UPDATE events SET position = (SELECT n FROM commit_positions WHERE repo = $1 AND ref = $2 AND sha = $3) WHERE partition = $4 AND seq = $5`, repo, ref, newSha, partition, seq)
	return err
}

// numbered sets Position of a ref that a unit with num moved to the position that the unit gave its commit.
func (s *Store) numbered(ctx context.Context, r meta.Ref, repo string, num meta.Numbering) meta.Ref {
	if num.Size() > 0 {
		r.Position, _ = s.PositionOf(ctx, repo, r.Name, r.Commit)
	}
	return r
}

func (s *Store) PositionTop(ctx context.Context, repo, ref string) (meta.Top, error) {
	var t meta.Top
	err := s.Pool.QueryRow(ctx, `SELECT n, sha FROM commit_positions WHERE repo = $1 AND ref = $2 ORDER BY n DESC LIMIT 1`, repo, ref).Scan(&t.N, &t.Sha)
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.Top{}, nil
	}
	if err != nil {
		return meta.Top{}, fmt.Errorf("postgres: read position top: %w", err)
	}
	return t, nil
}

func (s *Store) CommitAt(ctx context.Context, repo, ref string, n int64) (string, error) {
	var sha string
	err := s.Pool.QueryRow(ctx, `SELECT sha FROM commit_positions WHERE repo = $1 AND ref = $2 AND n = $3`, repo, ref, n).Scan(&sha)
	return sha, notFound(err, "read commit at position")
}

func (s *Store) PositionOf(ctx context.Context, repo, ref, sha string) (int64, error) {
	var n int64
	err := s.Pool.QueryRow(ctx, `SELECT n FROM commit_positions WHERE repo = $1 AND ref = $2 AND sha = $3`, repo, ref, sha).Scan(&n)
	return n, notFound(err, "read position")
}

func (s *Store) PositionBranch(ctx context.Context, repo, ref string) (meta.Branch, error) {
	var b meta.Branch
	err := s.Pool.QueryRow(ctx, `SELECT from_ref, from_n FROM position_branches WHERE repo = $1 AND ref = $2`, repo, ref).Scan(&b.Ref, &b.N)
	return b, notFound(err, "read position branch")
}

func notFound(err error, op string) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("postgres: %s: %w", op, err)
	}
	return nil
}

func (s *Store) StagePositions(ctx context.Context, repo, ref, stage string, from int64, shas []string, now time.Time) error {
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO commit_positions_stage (repo, ref, stage, i, sha, staged_at)
			SELECT $1, $2, $3, $4 + j.i - 1, j.sha, $6 FROM unnest($5::text[]) WITH ORDINALITY AS j(sha, i)
			ON CONFLICT (repo, ref, stage, i) DO NOTHING`, repo, ref, stage, from, shas, now)
		return err
	}, repo)
	return opErr("stage positions", err)
}

func (s *Store) AppendPositions(ctx context.Context, repo, ref, owner string, now time.Time, after string, shas []string) (bool, error) {
	var inserted int64
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		base := `b AS (SELECT n FROM commit_positions WHERE repo = $1 AND ref = $2 AND sha = $5
			AND n = (SELECT MAX(n) FROM commit_positions WHERE repo = $1 AND ref = $2))`
		if after == "" {
			base = `b AS (SELECT 0::bigint AS n WHERE NOT EXISTS (SELECT 1 FROM commit_positions WHERE repo = $1 AND ref = $2) AND $5::text = '')`
		}
		tag, err := tx.Exec(ctx, `
			WITH lease AS (SELECT 1 FROM land_leases WHERE repo = $1 AND ref = $2 AND owner = $3 AND lease_until > $4 FOR SHARE),
			`+base+`
			INSERT INTO commit_positions (repo, ref, n, sha)
			SELECT $1, $2, b.n + j.i, j.sha FROM b, unnest($6::text[]) WITH ORDINALITY AS j(sha, i)
			WHERE EXISTS (SELECT 1 FROM lease)`, repo, ref, owner, now, after, shas)
		inserted = tag.RowsAffected()
		return err
	}, repo)
	if err != nil {
		return false, opErr("append positions", err)
	}
	if inserted > 0 || len(shas) == 0 {
		return inserted > 0, nil
	}
	return false, sqlcore.LandLeaseLost(ctx, s.probe(), repo, ref, owner, now)
}

func (s *Store) ClearPositions(ctx context.Context, repo, ref, owner string, now time.Time, tip, top string) (bool, error) {
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		for _, table := range []string{"commit_positions_stage", "commit_positions"} {
			if _, err := tx.Exec(ctx, `DELETE FROM `+table+` WHERE repo = $1 AND ref = $2
				AND EXISTS (SELECT 1 FROM land_leases WHERE repo = $1 AND ref = $2 AND owner = $3 AND lease_until > $4)
				AND EXISTS (SELECT 1 FROM refs WHERE repo = $1 AND name = $2 AND commit_sha = $5)
				AND (SELECT sha FROM commit_positions WHERE repo = $1 AND ref = $2 ORDER BY n DESC LIMIT 1) = $6`, repo, ref, owner, now, tip, top); err != nil {
				return err
			}
		}
		return nil
	}, repo)
	if err != nil {
		return false, opErr("clear positions", err)
	}
	if err := sqlcore.LandLeaseLost(ctx, s.probe(), repo, ref, owner, now); err != nil {
		return false, err
	}
	t, err := s.PositionTop(ctx, repo, ref)
	return t.N == 0, err
}

func (s *Store) PruneStagedPositions(ctx context.Context, before time.Time) error {
	if _, err := s.Pool.Exec(ctx, `DELETE FROM commit_positions_stage WHERE staged_at < $1`, before); err != nil {
		return fmt.Errorf("postgres: prune staged positions: %w", err)
	}
	return nil
}

func (s *Store) ProtectedRepos(ctx context.Context) ([]string, error) {
	rows, err := s.Pool.Query(ctx, `SELECT repo FROM protected_refs WHERE cardinality(patterns) > 0 ORDER BY repo COLLATE "C"`)
	if err != nil {
		return nil, fmt.Errorf("postgres: list protected repos: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("postgres: list protected repos: %w", err)
	}
	return out, nil
}
