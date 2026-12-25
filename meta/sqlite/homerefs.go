package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) SetHomeGuards(ctx context.Context, repo string, g meta.HomeGuards, e meta.AuditEntry) error {
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, sqlcore.SetHomeGuards, repo, sqlcore.EncodeGuards(&g))
		if err != nil && strings.Contains(err.Error(), sqlcore.ClosedWithoutGuards) {
			return meta.ErrHomeClosed
		}
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return errors.Join(err, meta.ErrNotFound)
		}
		return keyAudit(ctx, tx, e)
	})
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
	commit, _, err := homeRef(ctx, s.db, repo, name)
	return commit, s.homeErr(ctx, "read home ref", repo, err)
}

func homeRef(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, repo, name string) (commit string, homed bool, err error) {
	err = q.QueryRowContext(ctx, sqlcore.ReadHomeRef, repo, name).Scan(&commit, &homed)
	return commit, homed, err
}

func (s *Store) AddHomeRefs(ctx context.Context, repo string, commits map[string]string) (int, error) {
	list, err := json.Marshal(commits)
	if err != nil {
		return 0, fmt.Errorf("sqlite: add home refs: %w", err)
	}
	var n int64
	err = inTx(ctx, s.db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, sqlcore.AddHomeRefs, repo, string(list))
		if err != nil {
			return err
		}
		if n, err = res.RowsAffected(); err != nil || n > 0 {
			return err
		}
		_, homed, err := homeRef(ctx, tx, repo, "")
		if err == nil && !homed {
			return meta.ErrNotFound
		}
		return err
	})
	return int(n), s.homeErr(ctx, "add home refs", repo, err)
}

func (s *Store) MoveHomeRef(ctx context.Context, repo, name, old, commit string, under *meta.HomeGuards, e *meta.AuditEntry) error {
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, sqlcore.MoveHomeRef, repo, name, old, commit, sqlcore.EncodeGuards(under))
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		switch {
		case err != nil:
			return err
		case n > 0 && e != nil:
			return keyAudit(ctx, tx, *e)
		case n > 0:
			return nil
		}
		current, homed, err := homeRef(ctx, tx, repo, name)
		if err != nil {
			return err
		}
		if !homed {
			return meta.ErrNotFound
		}
		return &meta.HomeRefConflict{Current: current}
	})
	return s.homeErr(ctx, "move home ref", repo, err)
}

// homeErr names the reason of a repository that has no home elsewhere, and wraps an error of the database.
func (s *Store) homeErr(ctx context.Context, op, repo string, err error) error {
	var conflict *meta.HomeRefConflict
	switch {
	case err == nil, errors.Is(err, meta.ErrHomeClosed), errors.As(err, &conflict):
		return err
	case errors.Is(err, meta.ErrNotFound):
		return s.lostOr(ctx, repo, func() error { return meta.ErrNotFound })
	}
	return fmt.Errorf("sqlite: %s: %w", op, err)
}
