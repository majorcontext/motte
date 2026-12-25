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
	m, err := s.move(ctx, repo)
	if err == nil && m.Home != home {
		return meta.RepoMove{}, meta.ErrMoveDiffers
	}
	return m, err
}

func (s *Store) Move(ctx context.Context, repo string) (meta.RepoMove, error) {
	m, err := s.move(ctx, repo)
	if errors.Is(err, meta.ErrNotFound) {
		if refused := s.refsRefused(ctx, repo, ""); refused != nil {
			return meta.RepoMove{}, refused
		}
	}
	return m, err
}

func (s *Store) move(ctx context.Context, repo string) (meta.RepoMove, error) {
	var home string
	var started, held, step int64
	err := s.db.QueryRowContext(ctx, sqlcore.ReadMove, repo).Scan(&home, &started, &held, &step)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.RepoMove{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.RepoMove{}, fmt.Errorf("sqlite: read move: %w", err)
	}
	return sqlcore.MoveOf(home, started, held, step), nil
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
	if _, err := s.move(ctx, repo); err != nil {
		return err
	}
	return meta.ErrHoldLost
}

func (s *Store) TakeMove(ctx context.Context, repo string, step meta.MoveStep) (meta.RepoMove, error) {
	res, err := s.db.ExecContext(ctx, sqlcore.TakeMove, repo, step.Name, step.Now.UnixMicro(), sqlcore.StepEnd(step))
	if err != nil {
		return meta.RepoMove{}, fmt.Errorf("sqlite: take move: %w", err)
	}
	m, err := s.Move(ctx, repo)
	if n, _ := res.RowsAffected(); err == nil && n == 0 {
		err = meta.ErrStepRuns
	}
	return m, err
}

func (s *Store) MovedRefs(ctx context.Context, repo string) (map[string]meta.MovedRef, error) {
	rows, err := s.db.QueryContext(ctx, sqlcore.MovedRefs, repo, "", -1)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list moved refs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]meta.MovedRef{}
	for rows.Next() {
		var r meta.MovedRef
		if err := rows.Scan(&r.Name, &r.Commit, &r.Pending, &r.Next); err != nil {
			return nil, fmt.Errorf("sqlite: list moved refs: %w", err)
		}
		out[r.Name] = r
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list moved refs: %w", err)
	}
	return out, nil
}

func (s *Store) PutMovedRefs(ctx context.Context, repo string, step meta.MoveStep, refs []meta.MovedRef) error {
	return s.lastOfStep(ctx, "put moved refs", repo, step,
		sqlcore.Stmt{SQL: sqlcore.PutMovedRefs, Args: []any{sqlcore.EncodeMovedRefs(refs)}},
		sqlcore.Stmt{SQL: sqlcore.KeepStep, Args: []any{sqlcore.StepEnd(step)}})
}

// lastOfStep runs stmts for a step in one unit. The last one changes a row only when the step has the move.
func (s *Store) lastOfStep(ctx context.Context, op, repo string, step meta.MoveStep, stmts ...sqlcore.Stmt) error {
	var n int64
	if err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		for _, st := range stmts {
			res, err := tx.ExecContext(ctx, st.SQL, append([]any{repo, step.Name, step.Now.UnixMicro()}, st.Args...)...)
			if err == nil {
				n, err = res.RowsAffected()
			}
			if err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("sqlite: %s: %w", op, err)
	}
	if n > 0 {
		return nil
	}
	if err := s.refsRefused(ctx, repo, ""); err != nil {
		return err
	}
	return meta.ErrStepLost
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
	var deleted, step, held, idle bool
	var home string
	if err := s.db.QueryRowContext(ctx, sqlcore.SwitchLost, w.Repo, w.Home, w.Token, now, w.Step.Name, w.Step.Now.UnixMicro()).Scan(&deleted, &home, &step, &held, &idle); err != nil {
		return fmt.Errorf("sqlite: read switch: %w", err)
	}
	return sqlcore.SwitchRefused(deleted, home, w.Home, step, held, idle)
}

func (s *Store) AbandonMove(ctx context.Context, repo string, step meta.MoveStep) error {
	return s.lastOfStep(ctx, "abandon move", repo, step, sqlcore.Stmt{SQL: sqlcore.ForgetMovedRefs}, sqlcore.Stmt{SQL: sqlcore.AbandonMove})
}
