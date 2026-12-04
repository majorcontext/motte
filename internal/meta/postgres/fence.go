package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/majorcontext/motte/meta"
)

type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// fence takes a shared key lock on the repos row first, so DeleteRepo waits for the write, and only then reads the
// tombstone in a later statement. A repo with no repos row takes no lock: only a row can be deleted.
func (s *Store) fence(ctx context.Context, tx pgx.Tx, repoText string) error {
	if s.fenceHook != nil {
		s.fenceHook()
	}
	if path, native := strings.CutPrefix(repoText, "native:"); native {
		if _, err := tx.Exec(ctx, `SELECT 1 FROM repos WHERE path = $1 FOR KEY SHARE`, path); err != nil {
			return err
		}
	}
	var deleted bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = $1)`, repoText).Scan(&deleted); err != nil {
		return err
	}
	if deleted {
		return meta.ErrRepoDeleted
	}
	if s.afterFenceHook != nil {
		s.afterFenceHook()
	}
	return nil
}

// lockRepoIdentity serializes CreateRepo and DeleteRepo of one path, also while the repos row does not exist, which
// FOR KEY SHARE cannot lock. A hash collision only serializes two paths.
func lockRepoIdentity(ctx context.Context, tx pgx.Tx, path string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('motte-repo:' || $1, 0))`, path)
	return err
}

// fenced runs fn in one transaction that starts with the fence of each non-empty repo.
func (s *Store) fenced(ctx context.Context, fn func(tx pgx.Tx) error, repos ...string) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	for _, r := range repos {
		if r == "" {
			continue
		}
		if err := s.fence(ctx, tx, r); err != nil {
			return err
		}
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// opErr wraps err with the operation, except nil and ErrRepoDeleted.
func opErr(op string, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, meta.ErrRepoDeleted) {
		return err
	}
	return fmt.Errorf("postgres: %s: %w", op, err)
}

// notFoundOrDeleted is ErrRepoDeleted when a tombstone has the repo text, and ErrNotFound otherwise.
func (s *Store) notFoundOrDeleted(ctx context.Context, repoText string) error {
	var deleted bool
	if err := s.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = $1)`, repoText).Scan(&deleted); err != nil {
		return fmt.Errorf("postgres: read tombstone: %w", err)
	}
	if deleted {
		return meta.ErrRepoDeleted
	}
	return meta.ErrNotFound
}
