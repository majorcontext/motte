package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/meta"
)

type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// fence takes the shared identity lock of the repo path as the first statement of the transaction, so DeleteRepo and
// CreateRepo, which take it exclusively, wait for the write and a write that waits finds the row or the tombstone in a
// later statement. A row that does not exist cannot be locked, so the lock is on the path hash and not on the row.
func (s *Store) fence(ctx context.Context, tx pgx.Tx, repoText string) error {
	return s.fenceBy(ctx, tx, repoText, "", `SELECT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = $1), '', '{}'::text[], false`)
}

// fenceRefs is fence for a write of a ref, a land or the protected refs, which also needs its home to be this server.
func (s *Store) fenceRefs(ctx context.Context, tx pgx.Tx, repoText string) error {
	return s.fenceMove(ctx, tx, repoText, "")
}

// fenceMove is fenceRefs for a write that moves or deletes the ref moves, which no fixed pattern may match. SetFixedRefs
// takes the lock of the fence exclusively, so a list that is stored first is seen here, and a write that is first is
// done before the list is stored. HoldMove does the same for the hold of a move, which refuses last, so an error for it
// means that nothing else refuses the write.
func (s *Store) fenceMove(ctx context.Context, tx pgx.Tx, repoText, moves string) error {
	return s.fenceBy(ctx, tx, repoText, moves, `SELECT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = $1), COALESCE(`+sqlcore.HomeOf("$1::text")+`, ''),
		COALESCE((SELECT fixed FROM protected_refs WHERE repo = $1), '{}'),
		EXISTS (SELECT 1 FROM repo_moves WHERE repo = $1 AND hold_until > clock_timestamp())`)
}

// fenceLeader is fenceMove for the leader of the lands and for the move itself, which a hold does not stop: the lands
// that are queued end before the switch.
func (s *Store) fenceLeader(ctx context.Context, tx pgx.Tx, repoText, moves string) error {
	if err := s.fenceMove(ctx, tx, repoText, moves); !errors.Is(err, meta.ErrMoving) {
		return err
	}
	return nil
}

func (s *Store) fenceBy(ctx context.Context, tx pgx.Tx, repoText, moves, query string) error {
	if s.fenceHook != nil {
		s.fenceHook()
	}
	var deleted, held bool
	var home string
	var fixed []string
	b := &pgx.Batch{}
	b.Queue(identityLockSQL(true), lockKey(repoText))
	b.Queue(query, repoText).QueryRow(func(row pgx.Row) error { return row.Scan(&deleted, &home, &fixed, &held) })
	if err := tx.SendBatch(ctx, b).Close(); err != nil {
		return err
	}
	if deleted {
		return meta.ErrRepoDeleted
	}
	if home != "" {
		return &meta.HomeElsewhere{Home: home}
	}
	if moves != "" && refname.MatchAny(fixed, moves) {
		return meta.ErrRefFixed
	}
	if held {
		return meta.ErrMoving
	}
	if s.afterFenceHook != nil {
		s.afterFenceHook()
	}
	return nil
}

// lockRepoIdentity serializes the fenced writes, CreateRepo and DeleteRepo of one path, also while the repos row does
// not exist. A hash collision only serializes two paths.
func lockRepoIdentity(ctx context.Context, tx pgx.Tx, path string, shared bool) error {
	_, err := tx.Exec(ctx, identityLockSQL(shared), path)
	return err
}

func identityLockSQL(shared bool) string {
	fn := "pg_advisory_xact_lock"
	if shared {
		fn += "_shared"
	}
	return `SELECT ` + fn + `(hashtextextended('motte-repo:' || $1, 0))`
}

// lockKey is the key of the identity lock of a repo text: the path of a native repository, and the text of another.
func lockKey(repoText string) string { return strings.TrimPrefix(repoText, "native:") }

func repoIdentityPath(repoText string) (string, bool) { return strings.CutPrefix(repoText, "native:") }

// fenced runs fn in one transaction that starts with the fence of each non-empty repo, in the order of their texts: two
// writes that share repos in another order deadlock when an exclusive lock waits between them.
func (s *Store) fenced(ctx context.Context, fn func(tx pgx.Tx) error, repos ...string) error {
	return s.fencedBy(ctx, s.fence, fn, repos...)
}

func (s *Store) fencedBy(ctx context.Context, fence func(context.Context, pgx.Tx, string) error, fn func(tx pgx.Tx) error, repos ...string) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	for _, r := range slices.Sorted(slices.Values(repos)) {
		if r == "" {
			continue
		}
		if err := fence(ctx, tx, r); err != nil {
			return err
		}
	}
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// opErr wraps err with the operation, except nil, ErrRepoDeleted, ErrRefFixed, ErrMoving and HomeElsewhere.
func opErr(op string, err error) error {
	if err == nil {
		return nil
	}
	var elsewhere *meta.HomeElsewhere
	if errors.Is(err, meta.ErrRepoDeleted) || errors.Is(err, meta.ErrRefFixed) || errors.Is(err, meta.ErrMoving) || errors.As(err, &elsewhere) {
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
