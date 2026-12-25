package sqlite

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) SetHomeGuards(ctx context.Context, repo, homeID string, g meta.HomeGuards, e meta.AuditEntry) error {
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, sqlcore.EndMark, repo); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, sqlcore.SetHomeGuards, repo, sqlcore.EncodeGuards(&g), homeID)
		if err != nil {
			return cmp.Or(sqlcore.GuardsRefused(err.Error()), err)
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return errors.Join(err, meta.ErrNotFound)
		}
		return keyAudit(ctx, tx, e)
	})
	if errors.Is(err, meta.ErrNotFound) {
		h, _, _, err := s.homeState(ctx, repo)
		return sqlcore.Refused(err, h.Guarded(homeID), meta.ErrHomeChanged)
	}
	return s.homeErr(ctx, "set home guards", repo, err)
}

func (s *Store) HomeRefs(ctx context.Context, repo string) (map[string]string, error) {
	rows, err := s.db.QueryContext(ctx, sqlcore.HomeRefs, repo, "", -1)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list home refs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]string{}
	for rows.Next() {
		var name, commit string
		if err := rows.Scan(&name, &commit); err != nil {
			return nil, fmt.Errorf("sqlite: list home refs: %w", err)
		}
		out[name] = commit
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list home refs: %w", err)
	}
	return out, nil
}

func (s *Store) HomeRef(ctx context.Context, repo, name string) (string, error) {
	commit, _, _, err := homeRef(ctx, s.db, repo, name)
	return commit, s.homeErr(ctx, "read home ref", repo, err)
}

func homeRef(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, repo, name string) (commit string, homed bool, id string, err error) {
	err = q.QueryRowContext(ctx, sqlcore.ReadHomeRef, repo, name).Scan(&commit, &homed, &id)
	return commit, homed, id, err
}

func (s *Store) AddHomeRefs(ctx context.Context, repo, homeID string, commits map[string]string) (int, error) {
	list, err := json.Marshal(commits)
	if err != nil {
		return 0, fmt.Errorf("sqlite: add home refs: %w", err)
	}
	var n int64
	err = inTx(ctx, s.db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, sqlcore.EndMark, repo); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, sqlcore.AddHomeRefs, repo, string(list), homeID)
		if err != nil {
			return err
		}
		if n, err = res.RowsAffected(); err != nil || n > 0 {
			return err
		}
		_, homed, id, err := homeRef(ctx, tx, repo, "")
		if err != nil {
			return err
		}
		return sqlcore.Homed(homed, id, homeID)
	})
	return int(n), s.homeErr(ctx, "add home refs", repo, err)
}

func (s *Store) MoveHomeRef(ctx context.Context, m meta.HomeRefMove) error {
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, sqlcore.EndMark, m.Repo); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, sqlcore.MoveHomeRef, m.Repo, m.Name, m.Old, m.Commit, sqlcore.EncodeGuards(m.Under), m.HomeID)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n > 0 {
			return err
		}
		current, homed, id, err := homeRef(ctx, tx, m.Repo, m.Name)
		if err == nil {
			err = sqlcore.Homed(homed, id, m.HomeID)
		}
		if err != nil {
			return err
		}
		return &meta.HomeRefConflict{Current: current}
	})
	return s.homeErr(ctx, "move home ref", m.Repo, err)
}

func (s *Store) AcceptHomeRef(ctx context.Context, m meta.HomeRefMove, e meta.AuditEntry) error {
	if done, err := s.unit(ctx, "accept home ref", 1, sqlcore.AcceptStmts(m, e, micros())); err != nil || done {
		return err
	}
	var current string
	if err := s.db.QueryRowContext(ctx, sqlcore.ReadAccepted, m.Repo, m.Name).Scan(&current); err != nil {
		return fmt.Errorf("sqlite: read accepted commit: %w", err)
	}
	h, _, _, err := s.homeState(ctx, m.Repo)
	return sqlcore.AcceptRefused(err, h, m, current)
}

func (s *Store) ReplacedRefs(ctx context.Context, repo string, after meta.ReplacedRef, limit int) (out []meta.ReplacedRef, err error) {
	rows, err := s.db.QueryContext(ctx, sqlcore.ReplacedRefs, repo, after.Kind, after.Name, limit)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list replaced refs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		r, err := sqlcore.ScanReplaced(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("sqlite: list replaced refs: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list replaced refs: %w", err)
	}
	return out, nil
}

func (s *Store) HomeTips(ctx context.Context, repo string, names ...string) ([]meta.HomeTip, error) {
	query, args := sqlcore.HomeTips, []any{repo, "", -1}
	if len(names) > 0 {
		list, err := json.Marshal(names)
		if err != nil {
			return nil, fmt.Errorf("sqlite: list home tips: %w", err)
		}
		query, args = sqlcore.HomeTipsNamed, []any{repo, string(list)}
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list home tips: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var tips []meta.HomeTip
	for rows.Next() {
		t, err := sqlcore.ScanTip(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("sqlite: list home tips: %w", err)
		}
		tips = append(tips, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list home tips: %w", err)
	}
	return tips, nil
}

func (s *Store) AddHomeTips(ctx context.Context, repo, homeID string, tips []meta.HomeTip) error {
	return s.writeTips(ctx, "add home tips", sqlcore.AddHomeTips, repo, homeID, tips)
}

func (s *Store) EndHomeTips(ctx context.Context, repo, homeID string, tips []meta.HomeTip) error {
	return s.writeTips(ctx, "end home tips", sqlcore.EndHomeTips, repo, homeID, tips)
}

func (s *Store) writeTips(ctx context.Context, op, query, repo, homeID string, tips []meta.HomeTip) error {
	return s.homeErr(ctx, op, repo, inTx(ctx, s.db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, query, repo, sqlcore.EncodeTips(tips), homeID, micros()); err != nil {
			return err
		}
		_, homed, id, err := homeRef(ctx, tx, repo, "")
		if err != nil {
			return err
		}
		return sqlcore.Homed(homed, id, homeID)
	}))
}

// homeErr names the reason of a repository that has no home elsewhere, and wraps an error of the database.
func (s *Store) homeErr(ctx context.Context, op, repo string, err error) error {
	var conflict *meta.HomeRefConflict
	switch {
	case err == nil, errors.Is(err, meta.ErrHomeClosed), errors.Is(err, meta.ErrHomeOpening), errors.Is(err, meta.ErrHomeChanged), errors.As(err, &conflict):
		return err
	case errors.Is(err, meta.ErrNotFound):
		return s.lostOr(ctx, repo, func() error { return meta.ErrNotFound })
	}
	return fmt.Errorf("sqlite: %s: %w", op, err)
}
