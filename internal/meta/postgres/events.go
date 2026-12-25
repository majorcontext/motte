package postgres

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) RefRules(ctx context.Context, repo string) (meta.RefRules, error) {
	var r meta.RefRules
	err := s.Pool.QueryRow(ctx, `SELECT patterns, fixed FROM protected_refs WHERE repo = $1`, repo).Scan(&r.Protected, &r.Fixed)
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.RefRules{}, nil
	}
	if err != nil {
		return meta.RefRules{}, fmt.Errorf("postgres: read ref rules: %w", err)
	}
	return r, nil
}

func (s *Store) SetProtectedRefs(ctx context.Context, repo string, patterns []string, until time.Time) error {
	return opErr("set protected refs", s.setRules(ctx, repo, patterns, until, `
		INSERT INTO protected_refs (repo, patterns) SELECT $1, $2::text[] WHERE clock_timestamp() < $3
		ON CONFLICT (repo) DO UPDATE SET patterns = EXCLUDED.patterns`, nil))
}

func (s *Store) SetFixedRefs(ctx context.Context, repo string, patterns []string, until time.Time, e meta.AuditEntry) error {
	return opErr("set fixed refs", s.setRules(ctx, repo, patterns, until, `
		INSERT INTO protected_refs (repo, patterns, fixed) SELECT $1, '{}', $2::text[] WHERE clock_timestamp() < $3
		ON CONFLICT (repo) DO UPDATE SET fixed = EXCLUDED.fixed`, &e))
}

// setRules stores e and then runs query, which compares the end of the grant with the clock. query is the last statement,
// because the insert of e can wait for another one with its ID. No other change of the rules runs beside the exclusive
// lock, so query waits for no row and its clock is the one after every wait. now() would be the time from before the lock.
func (s *Store) setRules(ctx context.Context, repo string, patterns []string, until time.Time, query string, e *meta.AuditEntry) error {
	fence := func(ctx context.Context, tx pgx.Tx, repo string) error {
		if err := lockRepoIdentity(ctx, tx, lockKey(repo), false); err != nil {
			return err
		}
		return s.fenceRefs(ctx, tx, repo)
	}
	return s.fencedBy(ctx, fence, func(tx pgx.Tx) error {
		if e != nil {
			if err := insertAudit(ctx, tx, *e); err != nil {
				return err
			}
		}
		tag, err := tx.Exec(ctx, query, repo, append([]string{}, patterns...), until)
		if err == nil && tag.RowsAffected() == 0 {
			return meta.ErrGrantEnded
		}
		return err
	}, repo)
}

// Events reads the rows first and the floor second, so a prune between the reads gives ErrEventsPruned and never a
// silent gap.
func (s *Store) Events(ctx context.Context, partition int, after int64, limit int) ([]meta.Event, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT partition, seq, repo, ref, old_commit, new_commit, generation, kind, at, position
		FROM events WHERE partition = $1 AND seq > $2 ORDER BY seq LIMIT $3`, partition, after, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres: list events: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[meta.Event])
	if err != nil {
		return nil, fmt.Errorf("postgres: list events: %w", err)
	}
	var floor int64
	if err := s.Pool.QueryRow(ctx, `SELECT floor FROM event_partitions WHERE partition = $1`, partition).Scan(&floor); err != nil {
		return nil, fmt.Errorf("postgres: read events floor: %w", err)
	}
	if after < floor {
		return nil, meta.ErrEventsPruned
	}
	return out, nil
}

func (s *Store) EventHeads(ctx context.Context) ([]int64, error) {
	rows, err := s.Pool.Query(ctx, `SELECT seq FROM event_partitions ORDER BY partition`)
	if err != nil {
		return nil, fmt.Errorf("postgres: read event heads: %w", err)
	}
	heads, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, fmt.Errorf("postgres: read event heads: %w", err)
	}
	return heads, nil
}

func (s *Store) PruneEvents(ctx context.Context, before time.Time) error {
	if _, err := s.Pool.Exec(ctx, `
		WITH gone AS (DELETE FROM events WHERE at < $1 RETURNING partition, seq),
		top AS (SELECT partition, max(seq) AS seq FROM gone GROUP BY partition)
		UPDATE event_partitions p SET floor = GREATEST(p.floor, top.seq) FROM top WHERE p.partition = top.partition`, before); err != nil {
		return fmt.Errorf("postgres: prune events: %w", err)
	}
	return nil
}

const subscriptionSelect = `
	SELECT s.id, s.url, s.secret, s.repo, s.created_at,
		(SELECT array_agg(c.cursor ORDER BY c.partition) FROM subscription_cursors c WHERE c.sub_id = s.id)
	FROM subscriptions s`

func (s *Store) CreateSubscription(ctx context.Context, sub meta.Subscription) (meta.Subscription, error) {
	var created meta.Subscription
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			WITH made AS (
				INSERT INTO subscriptions (id, url, secret, repo) VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO NOTHING
				RETURNING id, url, secret, repo, created_at),
			cursors AS (
				INSERT INTO subscription_cursors (sub_id, partition, cursor)
				SELECT made.id, p.partition, p.seq FROM made, event_partitions p RETURNING 1)
			SELECT made.id, made.url, made.secret, made.repo, made.created_at, (SELECT array_agg(seq ORDER BY partition) FROM event_partitions)
			FROM made`, sub.ID, sub.URL, sub.Secret, sub.Repo)
		if err != nil {
			return err
		}
		created, err = pgx.CollectOneRow(rows, pgx.RowToStructByPos[meta.Subscription])
		return err
	}, sub.Repo)
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.Subscription{}, meta.ErrExists
	}
	if err != nil {
		return meta.Subscription{}, opErr("create subscription", err)
	}
	return created, nil
}

func (s *Store) UpdateSubscription(ctx context.Context, sub meta.Subscription) (meta.Subscription, error) {
	for {
		out, err := s.updateSubscription(ctx, sub)
		if !errors.Is(err, errStaleRepo) {
			return out, err
		}
	}
}

var errStaleRepo = errors.New("postgres: subscription repo changed")

// updateSubscription fences the stored repo of the row as well as the requested one. It takes both locks in the order
// of the repo text, reads the stored repo again under them, and retries when it changed: only a tombstone of a repo
// that the row still has fails the update.
func (s *Store) updateSubscription(ctx context.Context, sub meta.Subscription) (meta.Subscription, error) {
	stored, err := s.subscriptionRepo(ctx, s.Pool, sub.ID, "")
	if err != nil {
		return meta.Subscription{}, err
	}
	if s.afterReadHook != nil {
		s.afterReadHook()
	}
	repos := []string{sub.Repo, stored}
	slices.Sort(repos)
	repos = slices.DeleteFunc(slices.Compact(repos), func(r string) bool { return r == "" })
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return meta.Subscription{}, fmt.Errorf("postgres: update subscription: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	for _, r := range repos {
		if path, native := strings.CutPrefix(r, "native:"); native {
			if err := lockRepoIdentity(ctx, tx, path, true); err != nil {
				return meta.Subscription{}, opErr("update subscription", err)
			}
		}
	}
	if now, err := s.subscriptionRepo(ctx, tx, sub.ID, " FOR UPDATE"); err != nil || now != stored {
		if err == nil {
			err = errStaleRepo
		}
		return meta.Subscription{}, err
	}
	for _, r := range repos {
		if err := s.fence(ctx, tx, r); err != nil {
			return meta.Subscription{}, opErr("update subscription", err)
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE subscriptions SET url = $2, secret = $3, repo = $4 WHERE id = $1`, sub.ID, sub.URL, sub.Secret, sub.Repo); err != nil {
		return meta.Subscription{}, opErr("update subscription", err)
	}
	rows, err := tx.Query(ctx, subscriptionSelect+` WHERE s.id = $1`, sub.ID)
	if err == nil {
		var out meta.Subscription
		if out, err = pgx.CollectOneRow(rows, pgx.RowToStructByPos[meta.Subscription]); err == nil {
			err = tx.Commit(ctx)
		}
		if err == nil {
			return out, nil
		}
	}
	return meta.Subscription{}, opErr("update subscription", err)
}

type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// subscriptionRepo is the stored repo of a subscription, or ErrNotFound. A lock of " FOR UPDATE" holds the row.
func (s *Store) subscriptionRepo(ctx context.Context, q rowQuerier, id, lock string) (string, error) {
	var repo string
	err := q.QueryRow(ctx, `SELECT repo FROM subscriptions WHERE id = $1`+lock, id).Scan(&repo)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", meta.ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("postgres: update subscription: %w", err)
	}
	return repo, nil
}

func (s *Store) Subscriptions(ctx context.Context) ([]meta.Subscription, error) {
	rows, err := s.Pool.Query(ctx, subscriptionSelect+` ORDER BY s.created_at, s.id COLLATE "C"`)
	if err != nil {
		return nil, fmt.Errorf("postgres: list subscriptions: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[meta.Subscription])
	if err != nil {
		return nil, fmt.Errorf("postgres: list subscriptions: %w", err)
	}
	return out, nil
}

func (s *Store) DeleteSubscription(ctx context.Context, id string) error {
	tag, err := s.Pool.Exec(ctx, `DELETE FROM subscriptions WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("postgres: delete subscription: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return meta.ErrNotFound
	}
	return nil
}

func (s *Store) AcquireLease(ctx context.Context, id string, partition int, owner string, now, until time.Time) (meta.Lease, error) {
	l := meta.Lease{ID: id, Partition: partition}
	err := s.Pool.QueryRow(ctx, `
		WITH taken AS (
			UPDATE subscription_cursors SET lease_owner = $3, lease_until = $5
			WHERE sub_id = $1 AND partition = $2 AND (lease_owner = $3 OR lease_until <= $4) RETURNING cursor)
		SELECT s.url, s.secret, s.repo, taken.cursor FROM taken, subscriptions s WHERE s.id = $1`,
		id, partition, owner, now, until).Scan(&l.URL, &l.Secret, &l.Repo, &l.Cursor)
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.Lease{}, sqlcore.LeaseLost(ctx, s.probe(), id, partition)
	}
	if err != nil {
		return meta.Lease{}, fmt.Errorf("postgres: acquire lease: %w", err)
	}
	return l, nil
}

func (s *Store) AdvanceCursor(ctx context.Context, id string, partition int, owner string, cursor int64) error {
	tag, err := s.Pool.Exec(ctx, `
		UPDATE subscription_cursors SET cursor = GREATEST(cursor, $4) WHERE sub_id = $1 AND partition = $2 AND lease_owner = $3`,
		id, partition, owner, cursor)
	if err != nil {
		return fmt.Errorf("postgres: advance cursor: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return sqlcore.LeaseLost(ctx, s.probe(), id, partition)
	}
	return nil
}
