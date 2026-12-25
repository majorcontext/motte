package postgres

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) SetHomeGuards(ctx context.Context, repo string, g meta.HomeGuards, e meta.AuditEntry) error {
	return homeErr("set home guards", s.fenced(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE repos SET home_guards = $2 WHERE 'native:' || path = $1 AND path = substr($1, 8) AND home IS NOT NULL`, repo, sqlcore.EncodeGuards(&g))
		if pgErr := (*pgconn.PgError)(nil); errors.As(err, &pgErr) && pgErr.ConstraintName == sqlcore.ClosedWithoutGuards {
			return meta.ErrHomeClosed
		}
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return meta.ErrNotFound
		}
		return insertAudit(ctx, tx, e)
	}, repo))
}

func (s *Store) HomeRefs(ctx context.Context, repo string) (map[string]string, error) {
	rows, err := s.Pool.Query(ctx, `SELECT name, commit_sha FROM home_refs WHERE repo = $1`, repo)
	if err != nil {
		return nil, fmt.Errorf("postgres: list home refs: %w", err)
	}
	out := map[string]string{}
	var name, commit string
	if _, err := pgx.ForEachRow(rows, []any{&name, &commit}, func() error { out[name] = commit; return nil }); err != nil {
		return nil, fmt.Errorf("postgres: list home refs: %w", err)
	}
	return out, nil
}

const readHomeRef = `SELECT COALESCE((SELECT commit_sha FROM home_refs WHERE repo = $1 AND name = $2), '')`

func (s *Store) HomeRef(ctx context.Context, repo, name string) (string, error) {
	var commit string
	if err := s.Pool.QueryRow(ctx, readHomeRef, repo, name).Scan(&commit); err != nil {
		return "", fmt.Errorf("postgres: read home ref: %w", err)
	}
	return commit, nil
}

func (s *Store) AddHomeRefs(ctx context.Context, repo string, commits map[string]string) (int, error) {
	names := slices.Sorted(maps.Keys(commits))
	list := make([]string, len(names))
	for i, name := range names {
		list[i] = commits[name]
	}
	n := 0
	err := homeErr("add home refs", s.fenced(ctx, func(tx pgx.Tx) error {
		if _, err := homed(ctx, tx, repo); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO home_refs (repo, name, commit_sha) SELECT $1, * FROM unnest($2::text[], $3::text[]) ON CONFLICT (repo, name) DO NOTHING`, repo, names, list)
		n = int(tag.RowsAffected())
		return err
	}, repo))
	return n, err
}

// homed returns the stored guards of a repository with a home elsewhere. Its lock keeps a change of the guards out until
// the end of tx, so no move under the old guards commits after the change.
func homed(ctx context.Context, tx pgx.Tx, repo string) (guards string, err error) {
	err = tx.QueryRow(ctx, `SELECT COALESCE(home_guards, '') FROM repos WHERE path = substr($1, 8) AND 'native:' || path = $1 AND home IS NOT NULL AND home_kid IS NULL FOR SHARE`, repo).Scan(&guards)
	if errors.Is(err, pgx.ErrNoRows) {
		err = meta.ErrNotFound
	}
	return guards, err
}

func (s *Store) MoveHomeRef(ctx context.Context, repo, name, old, commit string, under *meta.HomeGuards, e *meta.AuditEntry) error {
	return homeErr("move home ref", s.fenced(ctx, func(tx pgx.Tx) error {
		guards, err := homed(ctx, tx, repo)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE home_refs SET commit_sha = $4 WHERE repo = $1 AND name = $2 AND commit_sha = $3 AND $5`, repo, name, old, commit, under == nil || guards == sqlcore.EncodeGuards(under))
		if err != nil {
			return err
		}
		if tag.RowsAffected() > 0 {
			if e == nil {
				return nil
			}
			return insertAudit(ctx, tx, *e)
		}
		var current string
		if err := tx.QueryRow(ctx, readHomeRef, repo, name).Scan(&current); err != nil {
			return err
		}
		return &meta.HomeRefConflict{Current: current}
	}, repo))
}

func homeErr(op string, err error) error {
	var conflict *meta.HomeRefConflict
	if errors.Is(err, meta.ErrNotFound) || errors.Is(err, meta.ErrHomeClosed) || errors.As(err, &conflict) {
		return err
	}
	return opErr(op, err)
}
