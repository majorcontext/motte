package d1

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) RefRules(ctx context.Context, repo string) (meta.RefRules, error) {
	var protected, fixed string
	err := s.readOne(ctx, "read ref rules", []any{&protected, &fixed}, `SELECT patterns, fixed FROM protected_refs WHERE repo = ?`, repo)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.RefRules{}, nil
	}
	if err != nil {
		return meta.RefRules{}, err
	}
	r, err := sqlcore.DecodeRefRules(protected, fixed)
	if err != nil {
		return meta.RefRules{}, fmt.Errorf("d1: read ref rules: %w", err)
	}
	return r, nil
}

func (s *Store) SetProtectedRefs(ctx context.Context, repo string, patterns []string) error {
	raw, err := json.Marshal(append([]string{}, patterns...))
	if err != nil {
		return fmt.Errorf("d1: set protected refs: %w", err)
	}
	now := micros()
	res, err := s.write(ctx, "set protected refs", Q(`
		INSERT INTO protected_refs (repo, patterns) SELECT ?1, ?2 WHERE `+sqlcore.OwnsRefs("?1")+` AND `+sqlcore.NotHeld("?1", "?3")+`
		ON CONFLICT (repo) DO UPDATE SET patterns = excluded.patterns`, repo, string(raw), now))
	if err != nil {
		return err
	}
	if res[0].Changes == 0 {
		return s.refsLostOr(ctx, repo, "", now, func() error { return errors.New("d1: set protected refs: no row changed") })
	}
	return nil
}

func (s *Store) SetFixedRefs(ctx context.Context, repo string, patterns []string, e meta.AuditEntry) error {
	raw, err := json.Marshal(append([]string{}, patterns...))
	if err != nil {
		return fmt.Errorf("d1: set fixed refs: %w", err)
	}
	now := micros()
	res, err := s.write(ctx, "set fixed refs", Q(sqlcore.SetFixedRefs, repo, string(raw), now), auditStmt(sqlcore.FixedRefsAudit, e, now))
	if err != nil {
		return err
	}
	if res[0].Changes == 0 {
		return s.refsLostOr(ctx, repo, "", now, func() error { return errors.New("d1: set fixed refs: no row changed") })
	}
	return nil
}

// Events reads the rows first and the floor second, so a prune between the reads gives ErrEventsPruned and never a
// silent gap.
func (s *Store) Events(ctx context.Context, partition int, after int64, limit int) ([]meta.Event, error) {
	rows, err := s.read(ctx, "list events", `
		SELECT partition, seq, repo, ref, old_commit, new_commit, generation, kind, at, position
		FROM events WHERE partition = ? AND seq > ? ORDER BY seq LIMIT ?`, partition, after, limit)
	if err != nil {
		return nil, err
	}
	var out []meta.Event
	for _, row := range rows {
		var e meta.Event
		var at int64
		if err := row.Scan(&e.Partition, &e.Seq, &e.Repo, &e.Ref, &e.Old, &e.New, &e.Generation, &e.Kind, &at, &e.Position); err != nil {
			return nil, fmt.Errorf("d1: list events: %w", err)
		}
		e.At = time.UnixMicro(at).UTC()
		out = append(out, e)
	}
	var floor int64
	if err := s.readOne(ctx, "read events floor", []any{&floor}, `SELECT floor FROM event_partitions WHERE partition = ?`, partition); err != nil {
		return nil, err
	}
	if after < floor {
		return nil, meta.ErrEventsPruned
	}
	return out, nil
}

func (s *Store) EventHeads(ctx context.Context) ([]int64, error) {
	rows, err := s.read(ctx, "read event heads", `SELECT seq FROM event_partitions ORDER BY partition`)
	if err != nil {
		return nil, err
	}
	var heads []int64
	for _, row := range rows {
		var h int64
		if err := row.Scan(&h); err != nil {
			return nil, fmt.Errorf("d1: read event heads: %w", err)
		}
		heads = append(heads, h)
	}
	return heads, nil
}

func (s *Store) PruneEvents(ctx context.Context, before time.Time) error {
	_, err := s.write(ctx, "prune events",
		Q(`UPDATE event_partitions SET floor = max(floor, coalesce((SELECT max(seq) FROM events e WHERE e.partition = event_partitions.partition AND e.at < ?1), 0))`, before.UnixMicro()),
		Q(`DELETE FROM events WHERE at < ?`, before.UnixMicro()))
	return err
}

// CreateSubscription is one batch. The cursor rows insert only while the subscription has none, which holds exactly
// when the first statement created it; the last statement reads the cursors back.
func (s *Store) CreateSubscription(ctx context.Context, sub meta.Subscription) (meta.Subscription, error) {
	res, err := s.write(ctx, "create subscription",
		Q(`INSERT INTO subscriptions (id, url, secret, repo, created_at) SELECT ?1, ?2, ?3, ?4, ?5 WHERE (?4 = '' OR `+sqlcore.NotDeleted("?4")+`)
			ON CONFLICT (id) DO NOTHING RETURNING created_at`, sub.ID, sub.URL, sub.Secret, sub.Repo, micros()),
		Q(`INSERT INTO subscription_cursors (sub_id, partition, cursor) SELECT ?1, partition, seq FROM event_partitions
			WHERE EXISTS (SELECT 1 FROM subscriptions WHERE id = ?1) AND NOT EXISTS (SELECT 1 FROM subscription_cursors WHERE sub_id = ?1)`, sub.ID),
		Q(`SELECT cursor FROM subscription_cursors WHERE sub_id = ? ORDER BY partition`, sub.ID))
	if err != nil {
		return meta.Subscription{}, err
	}
	var created int64
	if err := scanFirst(res[0].Rows, "create subscription", []any{&created}); errors.Is(err, sql.ErrNoRows) {
		return meta.Subscription{}, s.lostOr(ctx, sub.Repo, func() error { return meta.ErrExists })
	} else if err != nil {
		return meta.Subscription{}, err
	}
	sub.Cursors = nil
	for _, row := range res[2].Rows {
		var c int64
		if err := row.Scan(&c); err != nil {
			return meta.Subscription{}, fmt.Errorf("d1: create subscription: %w", err)
		}
		sub.Cursors = append(sub.Cursors, c)
	}
	sub.CreatedAt = time.UnixMicro(created).UTC()
	return sub, nil
}

func (s *Store) UpdateSubscription(ctx context.Context, sub meta.Subscription) (meta.Subscription, error) {
	res, err := s.write(ctx, "update subscription", Q(`UPDATE subscriptions SET url = ?1, secret = ?2, repo = ?3 WHERE id = ?4 AND (?3 = '' OR `+sqlcore.NotDeleted("?3")+`) AND (subscriptions.repo = '' OR `+sqlcore.NotDeleted("subscriptions.repo")+`)`, sub.URL, sub.Secret, sub.Repo, sub.ID))
	if err != nil {
		return meta.Subscription{}, err
	}
	if res[0].Changes == 0 {
		var deleted bool
		if err := s.readOne(ctx, "read tombstone", []any{&deleted}, `SELECT EXISTS (SELECT 1 FROM repo_deletions WHERE repo IN (?1, (SELECT repo FROM subscriptions WHERE id = ?2)))`, sub.Repo, sub.ID); err != nil {
			return meta.Subscription{}, err
		}
		if deleted {
			return meta.Subscription{}, meta.ErrRepoDeleted
		}
		return meta.Subscription{}, meta.ErrNotFound
	}
	all, err := s.Subscriptions(ctx)
	if err != nil {
		return meta.Subscription{}, err
	}
	for _, got := range all {
		if got.ID == sub.ID {
			return got, nil
		}
	}
	return meta.Subscription{}, meta.ErrNotFound
}

// Subscriptions lists in pages of subscriptions by creation order, and reads the cursors of each page in a second query,
// so a response holds neither every subscription nor the url of a subscription once for each partition.
func (s *Store) Subscriptions(ctx context.Context) ([]meta.Subscription, error) {
	var out []meta.Subscription
	created, id, n := int64(-MaxInt), "", s.page(25)
	for {
		rows, err := s.read(ctx, "list subscriptions", `SELECT id, url, secret, repo, created_at FROM subscriptions
			WHERE created_at > ?1 OR (created_at = ?1 AND id > ?2) ORDER BY created_at, id LIMIT ?3`, created, id, n)
		if err != nil {
			return nil, err
		}
		ids := make([]string, 0, len(rows))
		first := len(out)
		for _, row := range rows {
			var sub meta.Subscription
			if err := row.Scan(&sub.ID, &sub.URL, &sub.Secret, &sub.Repo, &created); err != nil {
				return nil, fmt.Errorf("d1: list subscriptions: %w", err)
			}
			id, sub.CreatedAt = sub.ID, time.UnixMicro(created).UTC()
			ids = append(ids, sub.ID)
			out = append(out, sub)
		}
		if len(ids) > 0 {
			if err := s.fillCursors(ctx, out[first:], ids); err != nil {
				return nil, err
			}
		}
		if len(rows) < n {
			return withCursors(out), nil
		}
	}
}

func (s *Store) fillCursors(ctx context.Context, subs []meta.Subscription, ids []string) error {
	raw, _ := json.Marshal(ids)
	rows, err := s.read(ctx, "list subscription cursors", `SELECT sub_id, cursor FROM subscription_cursors WHERE sub_id IN (SELECT value FROM json_each(?)) ORDER BY sub_id, partition`, string(raw))
	if err != nil {
		return err
	}
	at := map[string]*meta.Subscription{}
	for i := range subs {
		at[subs[i].ID] = &subs[i]
	}
	for _, row := range rows {
		var subID string
		var cursor int64
		if err := row.Scan(&subID, &cursor); err != nil {
			return fmt.Errorf("d1: list subscription cursors: %w", err)
		}
		if sub := at[subID]; sub != nil {
			sub.Cursors = append(sub.Cursors, cursor)
		}
	}
	return nil
}

// withCursors drops a subscription that has no cursor row, as the join of the other backends does.
func withCursors(subs []meta.Subscription) []meta.Subscription {
	var out []meta.Subscription
	for _, sub := range subs {
		if len(sub.Cursors) > 0 {
			out = append(out, sub)
		}
	}
	return out
}

func (s *Store) DeleteSubscription(ctx context.Context, id string) error {
	res, err := s.write(ctx, "delete subscription", Q(`DELETE FROM subscriptions WHERE id = ?`, id))
	if err != nil {
		return err
	}
	if res[0].Changes == 0 {
		return meta.ErrNotFound
	}
	return nil
}

func (s *Store) AcquireLease(ctx context.Context, id string, partition int, owner string, now, until time.Time) (meta.Lease, error) {
	res, err := s.write(ctx, "acquire lease", Q(`
		UPDATE subscription_cursors SET lease_owner = ?3, lease_until = ?5
		WHERE sub_id = ?1 AND partition = ?2 AND (lease_owner = ?3 OR lease_until <= ?4)
		RETURNING cursor, (SELECT url FROM subscriptions WHERE id = ?1), (SELECT secret FROM subscriptions WHERE id = ?1), (SELECT repo FROM subscriptions WHERE id = ?1)`,
		id, partition, owner, now.UnixMicro(), until.UnixMicro()))
	if err != nil {
		return meta.Lease{}, err
	}
	l := meta.Lease{ID: id, Partition: partition}
	if err := scanFirst(res[0].Rows, "acquire lease", []any{&l.Cursor, &l.URL, &l.Secret, &l.Repo}); errors.Is(err, sql.ErrNoRows) {
		return meta.Lease{}, sqlcore.LeaseLost(ctx, s.probe(), id, partition)
	} else if err != nil {
		return meta.Lease{}, err
	}
	return l, nil
}

func (s *Store) AdvanceCursor(ctx context.Context, id string, partition int, owner string, cursor int64) error {
	res, err := s.write(ctx, "advance cursor", Q(`
		UPDATE subscription_cursors SET cursor = max(cursor, ?4) WHERE sub_id = ?1 AND partition = ?2 AND lease_owner = ?3`, id, partition, owner, cursor))
	if err != nil {
		return err
	}
	if res[0].Changes == 0 {
		return sqlcore.LeaseLost(ctx, s.probe(), id, partition)
	}
	return nil
}
