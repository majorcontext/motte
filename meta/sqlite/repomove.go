package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) StartMove(ctx context.Context, repo, home string) (meta.RepoMove, error) {
	if _, err := s.db.ExecContext(ctx, sqlcore.StartMove, repo, home, micros()); err != nil {
		return meta.RepoMove{}, fmt.Errorf("sqlite: start move: %w", err)
	}
	if err := s.refsRefused(ctx, repo, ""); err != nil {
		return meta.RepoMove{}, err
	}
	m, _, err := s.move(ctx, repo)
	if err == nil && m.Home != home {
		return meta.RepoMove{}, meta.ErrMoveDiffers
	}
	return m, err
}

func (s *Store) move(ctx context.Context, repo string) (meta.RepoMove, string, error) {
	var home, token string
	var started, until int64
	err := s.db.QueryRowContext(ctx, sqlcore.ReadMove, repo).Scan(&home, &started, &until, &token)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.RepoMove{}, "", meta.ErrNotFound
	}
	if err != nil {
		return meta.RepoMove{}, "", fmt.Errorf("sqlite: read move: %w", err)
	}
	return sqlcore.MoveOf(home, started, until), token, nil
}

func (s *Store) HoldMove(ctx context.Context, repo, token string, d time.Duration) error {
	now := micros()
	res, err := s.db.ExecContext(ctx, sqlcore.HoldMove, repo, token, now+d.Microseconds(), now, int64(math.MaxInt64))
	if err != nil {
		return fmt.Errorf("sqlite: hold move: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return err
	}
	if err := s.refsRefused(ctx, repo, ""); err != nil {
		return err
	}
	if _, _, err := s.move(ctx, repo); err != nil {
		return err
	}
	return meta.ErrHoldLost
}

func (s *Store) SwitchHome(ctx context.Context, w meta.HomeSwitch, e meta.AuditEntry) error {
	now := micros()
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		for i, st := range sqlcore.SwitchStmts(w, e, now) {
			res, err := tx.ExecContext(ctx, st.SQL, st.Args...)
			if err != nil {
				return err
			}
			if n, err := res.RowsAffected(); err != nil || i == 0 && n == 0 {
				return errors.Join(err, sql.ErrNoRows)
			}
		}
		return nil
	})
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("sqlite: switch home: %w", err)
	}
	var deleted, held, idle bool
	var home string
	if err := s.db.QueryRowContext(ctx, sqlcore.SwitchLost, w.Repo, w.Home, w.Token, now).Scan(&deleted, &home, &held, &idle); err != nil {
		return fmt.Errorf("sqlite: read switch: %w", err)
	}
	return sqlcore.SwitchRefused(deleted, home, w.Home, held, idle)
}

func (s *Store) AbandonMove(ctx context.Context, repo string) error {
	if _, err := s.db.ExecContext(ctx, sqlcore.AbandonMove, repo); err != nil {
		return fmt.Errorf("sqlite: abandon move: %w", err)
	}
	return s.refsRefused(ctx, repo, "")
}
