package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func execStmts(ctx context.Context, tx *sql.Tx, stmts []sqlcore.Stmt) error {
	for _, st := range stmts {
		if _, err := tx.ExecContext(ctx, st.SQL, st.Args...); err != nil {
			return err
		}
	}
	return nil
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
	err := s.db.QueryRowContext(ctx, `SELECT n, sha FROM commit_positions WHERE repo = ?1 AND ref = ?2 ORDER BY n DESC LIMIT 1`, repo, ref).Scan(&t.N, &t.Sha)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.Top{}, nil
	}
	if err != nil {
		return meta.Top{}, fmt.Errorf("sqlite: read position top: %w", err)
	}
	return t, nil
}

func (s *Store) CommitAt(ctx context.Context, repo, ref string, n int64) (string, error) {
	var sha string
	err := s.db.QueryRowContext(ctx, `SELECT sha FROM commit_positions WHERE repo = ?1 AND ref = ?2 AND n = ?3`, repo, ref, n).Scan(&sha)
	return sha, notFound(err, "read commit at position")
}

func (s *Store) PositionOf(ctx context.Context, repo, ref, sha string) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx, `SELECT n FROM commit_positions WHERE repo = ?1 AND ref = ?2 AND sha = ?3`, repo, ref, sha).Scan(&n)
	return n, notFound(err, "read position")
}

func (s *Store) PositionBranch(ctx context.Context, repo, ref string) (meta.Branch, error) {
	var b meta.Branch
	err := s.db.QueryRowContext(ctx, `SELECT from_ref, from_n FROM position_branches WHERE repo = ?1 AND ref = ?2`, repo, ref).Scan(&b.Ref, &b.N)
	return b, notFound(err, "read position branch")
}

func notFound(err error, op string) error {
	if errors.Is(err, sql.ErrNoRows) {
		return meta.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("sqlite: %s: %w", op, err)
	}
	return nil
}

func (s *Store) StagePositions(ctx context.Context, repo, ref, stage string, from int64, shas []string, now time.Time) error {
	raw, _ := json.Marshal(shas)
	res, err := s.db.ExecContext(ctx, `
		INSERT INTO commit_positions_stage (repo, ref, stage, i, sha, staged_at)
		SELECT ?1, ?2, ?3, ?4 + j.key, j.value, ?6 FROM json_each(?5) j WHERE `+sqlcore.NotDeleted("?1")+`
		ON CONFLICT (repo, ref, stage, i) DO NOTHING`, repo, ref, stage, from, string(raw), now.UnixMicro())
	if err != nil {
		return fmt.Errorf("sqlite: stage positions: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 && len(shas) > 0 {
		return s.repoDeleted(ctx, repo)
	}
	return nil
}

func (s *Store) AppendPositions(ctx context.Context, repo, ref, owner string, now time.Time, after string, shas []string) (bool, error) {
	raw, _ := json.Marshal(shas)
	base, cond := `(SELECT n FROM commit_positions WHERE repo = ?1 AND ref = ?2 AND sha = ?5)`, `b.n = (SELECT MAX(n) FROM commit_positions WHERE repo = ?1 AND ref = ?2)`
	if after == "" {
		base, cond = `0`, `NOT EXISTS (SELECT 1 FROM commit_positions WHERE repo = ?1 AND ref = ?2)`
	}
	res, err := s.db.ExecContext(ctx, `
		INSERT INTO commit_positions (repo, ref, n, sha)
		SELECT ?1, ?2, b.n + j.key + 1, j.value FROM (SELECT `+base+` AS n) b, json_each(?6) j
		WHERE `+sqlcore.LeaseHeld+` AND `+sqlcore.NotDeleted("?1")+` AND `+cond, repo, ref, owner, now.UnixMicro(), after, string(raw))
	if err != nil {
		return false, fmt.Errorf("sqlite: append positions: %w", err)
	}
	if n, _ := res.RowsAffected(); n > 0 || len(shas) == 0 {
		return n > 0, nil
	}
	return false, s.lostOr(ctx, repo, func() error { return sqlcore.LandLeaseLost(ctx, s.probe(), repo, ref, owner, now) })
}

func (s *Store) ClearPositions(ctx context.Context, repo, ref, owner string, now time.Time, tip, top string) (bool, error) {
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		for _, table := range []string{"commit_positions_stage", "commit_positions"} {
			if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE repo = ?1 AND ref = ?2 AND `+sqlcore.LeaseHeld+` AND `+sqlcore.NotDeleted("?1")+` AND `+sqlcore.ClearGuard, repo, ref, owner, now.UnixMicro(), tip, top); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("sqlite: clear positions: %w", err)
	}
	if err := s.lostOr(ctx, repo, func() error { return sqlcore.LandLeaseLost(ctx, s.probe(), repo, ref, owner, now) }); err != nil {
		return false, err
	}
	t, err := s.PositionTop(ctx, repo, ref)
	return t.N == 0, err
}

func (s *Store) PruneStagedPositions(ctx context.Context, before time.Time) error {
	if _, err := s.db.ExecContext(ctx, `DELETE FROM commit_positions_stage WHERE staged_at < ?`, before.UnixMicro()); err != nil {
		return fmt.Errorf("sqlite: prune staged positions: %w", err)
	}
	return nil
}

func (s *Store) ProtectedRepos(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT repo FROM protected_refs WHERE patterns <> '[]' ORDER BY repo`)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list protected repos: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var r string
		if err := rows.Scan(&r); err != nil {
			return nil, fmt.Errorf("sqlite: list protected repos: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) MergeRefNumbered(ctx context.Context, repo, name string, expect int64, sha, kind string, num meta.Numbering, actor *meta.Actor) (meta.Ref, error) {
	return s.swapRef(ctx, mergeWriter.as(kind), "", 0, repo, name, expect, sha, num, actor)
}

// dropLandMeta removes the land log, head and lease of a deleted ref in the transaction of the delete.
func dropLandMeta(ctx context.Context, tx *sql.Tx, repo, name string) error {
	for _, table := range append([]string{"land_log", "land_heads", "land_leases"}, sqlcore.PositionTables...) {
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE repo = ? AND ref = ?`, repo, name); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) UpdateRef(ctx context.Context, repo, name, old, new, kind string, actor *meta.Actor) (meta.Ref, error) {
	return s.UpdateRefNumbered(ctx, repo, name, old, new, kind, meta.Numbering{}, actor)
}
