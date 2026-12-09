package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"go.majorcontext.com/motte/meta"
)

const readHistoryMark = `SELECT COALESCE((SELECT commit_sha FROM history_marks WHERE repo = $1), ''), COALESCE((SELECT epoch FROM history_marks WHERE repo = $1), 0)`

func (s *Store) HistoryMark(ctx context.Context, repo string) (meta.HistoryMark, error) {
	var m meta.HistoryMark
	if err := s.Pool.QueryRow(ctx, readHistoryMark, repo).Scan(&m.Commit, &m.Epoch); err != nil {
		return meta.HistoryMark{}, fmt.Errorf("postgres: read history mark: %w", err)
	}
	return m, nil
}

func (s *Store) SetHistoryMark(ctx context.Context, repo, commit string, expect meta.HistoryMark) error {
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			INSERT INTO history_marks (repo, commit_sha, epoch) SELECT $1, $2, 0
			WHERE ($3 = '' AND $4::bigint = 0) OR EXISTS (SELECT 1 FROM history_marks WHERE repo = $1)
			ON CONFLICT (repo) DO UPDATE SET commit_sha = EXCLUDED.commit_sha, updated_at = now()
			WHERE history_marks.commit_sha = $3 AND history_marks.epoch = $4`, repo, commit, expect.Commit, expect.Epoch)
		if err != nil || tag.RowsAffected() > 0 {
			return err
		}
		var cur meta.HistoryMark
		if err := tx.QueryRow(ctx, readHistoryMark, repo).Scan(&cur.Commit, &cur.Epoch); err != nil {
			return err
		}
		return &meta.HistoryMarkConflict{Current: cur}
	}, repo)
	var conflict *meta.HistoryMarkConflict
	if errors.As(err, &conflict) {
		return err
	}
	return opErr("set history mark", err)
}

func (s *Store) InvalidateHistoryMarks(ctx context.Context, repo string) error {
	return opErr("invalidate history mark", s.fenced(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO history_marks (repo, commit_sha, epoch) VALUES ($1, '', 1)
			ON CONFLICT (repo) DO UPDATE SET commit_sha = '', epoch = history_marks.epoch + 1, updated_at = now()`, repo)
		return err
	}, repo))
}
