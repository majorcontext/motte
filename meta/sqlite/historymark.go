package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) HistoryMark(ctx context.Context, repo string) (meta.HistoryMark, error) {
	var m meta.HistoryMark
	var deleted bool
	if err := s.db.QueryRowContext(ctx, sqlcore.ReadHistoryMark, repo).Scan(&m.Commit, &m.Epoch, &deleted); err != nil {
		return meta.HistoryMark{}, fmt.Errorf("sqlite: read history mark: %w", err)
	}
	return m, nil
}

func (s *Store) SetHistoryMark(ctx context.Context, repo, commit string, expect meta.HistoryMark) error {
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, sqlcore.SetHistoryMark, repo, commit, expect.Commit, expect.Epoch, micros())
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n > 0 {
			return err
		}
		var cur meta.HistoryMark
		var deleted bool
		if err := tx.QueryRowContext(ctx, sqlcore.ReadHistoryMark, repo).Scan(&cur.Commit, &cur.Epoch, &deleted); err != nil {
			return err
		}
		if deleted {
			return meta.ErrRepoDeleted
		}
		return &meta.HistoryMarkConflict{Current: cur}
	})
	return markErr("set history mark", err)
}

func (s *Store) InvalidateHistoryMarks(ctx context.Context, repo string) error {
	res, err := s.db.ExecContext(ctx, sqlcore.InvalidateHistoryMark, repo, micros())
	if err != nil {
		return fmt.Errorf("sqlite: invalidate history mark: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return meta.ErrRepoDeleted
	}
	return nil
}

func markErr(op string, err error) error {
	var conflict *meta.HistoryMarkConflict
	switch {
	case err == nil, errors.Is(err, meta.ErrRepoDeleted), errors.As(err, &conflict):
		return err
	}
	return fmt.Errorf("sqlite: %s: %w", op, err)
}
