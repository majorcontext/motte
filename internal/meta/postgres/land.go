package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

type logJSON struct {
	I     int      `json:"i"`
	Old   string   `json:"old"`
	New   string   `json:"new"`
	Paths []string `json:"paths"`
}

type doneJSON struct {
	ID     string `json:"id"`
	Result string `json:"result"`
	Landed bool   `json:"landed"`
}

func (s *Store) EnqueueLand(ctx context.Context, r meta.LandRequest, now time.Time) (meta.LandItem, error) {
	item := meta.LandItem{LandRequest: meta.LandRequest{ID: r.ID, Repo: r.Repo}}
	var state string
	fence := func(ctx context.Context, tx pgx.Tx, repo string) error {
		err := s.fenceRefs(ctx, tx, repo)
		if !errors.Is(err, meta.ErrMoving) {
			return err
		}
		var known bool
		if qerr := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM land_queue WHERE repo = $1 AND id = $2)`, repo, r.ID).Scan(&known); qerr != nil || known {
			return qerr
		}
		return err
	}
	err := s.fencedBy(ctx, fence, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `
			INSERT INTO land_queue (repo, id, ref, base, head, kind, expect_tree, enqueued_at, actor) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
			ON CONFLICT (repo, id) DO UPDATE SET id = land_queue.id
			RETURNING seq, ref, base, head, kind, expect_tree, state, result, COALESCE(generation, 0), acked`, r.Repo, r.ID, r.Ref, r.Base, r.Head, r.Kind, r.ExpectTree, now, meta.EncodeActor(r.Actor)).
			Scan(&item.Seq, &item.Ref, &item.Base, &item.Head, &item.Kind, &item.ExpectTree, &state, &item.Result, &item.Generation, &item.Acked)
	}, r.Repo)
	if err != nil {
		return meta.LandItem{}, opErr("enqueue land", err)
	}
	item.State = meta.LandState(state)
	return item, nil
}

func (s *Store) LandItem(ctx context.Context, repo, id string) (meta.LandItem, error) {
	item := meta.LandItem{LandRequest: meta.LandRequest{ID: id, Repo: repo}}
	var state string
	err := s.Pool.QueryRow(ctx, `SELECT seq, ref, base, head, kind, expect_tree, state, result, COALESCE(generation, 0), acked FROM land_queue WHERE repo = $1 AND id = $2`, repo, id).
		Scan(&item.Seq, &item.Ref, &item.Base, &item.Head, &item.Kind, &item.ExpectTree, &state, &item.Result, &item.Generation, &item.Acked)
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.LandItem{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.LandItem{}, fmt.Errorf("postgres: read land: %w", err)
	}
	item.State = meta.LandState(state)
	return item, nil
}

func (s *Store) LandPending(ctx context.Context) ([]meta.LandKey, error) {
	rows, err := s.Pool.Query(ctx, `SELECT DISTINCT repo, ref FROM land_queue WHERE state <> 'done'`)
	if err != nil {
		return nil, fmt.Errorf("postgres: list pending lands: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[meta.LandKey])
	if err != nil {
		return nil, fmt.Errorf("postgres: list pending lands: %w", err)
	}
	return out, nil
}

func (s *Store) LandPendingPage(ctx context.Context, after meta.LandKey, limit int) ([]meta.LandKey, error) {
	if limit < 1 {
		return nil, nil
	}
	rows, err := s.Pool.Query(ctx, `SELECT DISTINCT repo, ref FROM land_queue WHERE state <> 'done' AND (repo > $1 OR (repo = $1 AND ref > $2)) ORDER BY repo, ref LIMIT $3`, after.Repo, after.Ref, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres: list pending lands: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[meta.LandKey])
	if err != nil {
		return nil, fmt.Errorf("postgres: list pending lands: %w", err)
	}
	return out, nil
}

func (s *Store) AcquireLandLease(ctx context.Context, repo, ref, owner string, now, until time.Time) (time.Time, error) {
	var tag pgconn.CommandTag
	err := s.fenced(ctx, func(tx pgx.Tx) (err error) {
		tag, err = tx.Exec(ctx, `
			INSERT INTO land_leases (repo, ref, owner, lease_until) VALUES ($1, $2, $3, $5)
			ON CONFLICT (repo, ref) DO UPDATE SET owner = $3, lease_until = $5
			WHERE land_leases.owner = $3 OR land_leases.lease_until <= $4`, repo, ref, owner, now, until)
		return err
	}, repo)
	if err != nil {
		return time.Time{}, opErr("acquire land lease", err)
	}
	if tag.RowsAffected() > 0 {
		return until, nil
	}
	return sqlcore.LandLeaseBusy(ctx, s.probe(), repo, ref, now)
}

func (s *Store) ReleaseLandLease(ctx context.Context, repo, ref, owner string) error {
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE land_leases SET lease_until = 'epoch' WHERE repo = $1 AND ref = $2 AND owner = $3`, repo, ref, owner); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE land_queue SET state = 'pending' WHERE repo = $1 AND ref = $2 AND state = 'claimed' AND owner = $3`, repo, ref, owner)
		return err
	})
	if err != nil {
		return fmt.Errorf("postgres: release land lease: %w", err)
	}
	return nil
}

func (s *Store) ClaimLands(ctx context.Context, repo, ref, owner string, now time.Time, limit int) ([]meta.LandItem, error) {
	var out []meta.LandItem
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			WITH lease AS (SELECT 1 FROM land_leases WHERE repo = $1 AND ref = $2 AND owner = $3 AND lease_until > $4 FOR SHARE),
			picked AS (
				SELECT id FROM land_queue WHERE repo = $1 AND ref = $2 AND state <> 'done' AND EXISTS (SELECT 1 FROM lease)
				ORDER BY seq LIMIT (
					SELECT CASE WHEN f.interrupted + CASE WHEN f.state = 'claimed' AND f.owner <> $3 THEN 1 ELSE 0 END >= $6 THEN least($5::bigint, 1) ELSE $5 END
					FROM land_queue f WHERE f.repo = $1 AND f.ref = $2 AND f.state <> 'done' ORDER BY f.seq LIMIT 1))
			UPDATE land_queue q SET state = 'claimed', owner = $3,
				interrupted = q.interrupted + CASE WHEN q.state = 'claimed' AND q.owner <> $3 THEN 1 ELSE 0 END
			FROM picked WHERE q.repo = $1 AND q.id = picked.id AND q.state <> 'done'
			RETURNING q.id, q.seq, q.base, q.head, q.kind, q.expect_tree, q.actor, q.interrupted`, repo, ref, owner, now, limit, meta.LandAlone)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (meta.LandItem, error) {
			it := meta.LandItem{LandRequest: meta.LandRequest{Repo: repo, Ref: ref}, State: meta.LandStateClaimed}
			var actor string
			err := r.Scan(&it.ID, &it.Seq, &it.Base, &it.Head, &it.Kind, &it.ExpectTree, &actor, &it.Interrupted)
			it.Actor = meta.DecodeActor(actor)
			return it, err
		})
		return err
	}, repo)
	if err != nil {
		return nil, opErr("claim lands", err)
	}
	if len(out) == 0 {
		return nil, sqlcore.LandLeaseLost(ctx, s.probe(), repo, ref, owner, now)
	}
	slices.SortFunc(out, func(a, b meta.LandItem) int { return int(a.Seq - b.Seq) })
	return out, nil
}

func doneRows(results []meta.LandDone) []byte {
	rows := make([]doneJSON, len(results))
	for i, r := range results {
		rows[i] = doneJSON{ID: r.ID, Result: r.Result, Landed: r.Landed}
	}
	raw, _ := json.Marshal(rows)
	return raw
}

func (s *Store) LandRef(ctx context.Context, m meta.LandMove, owner string, now time.Time) (meta.Ref, error) {
	logRows := make([]logJSON, len(m.Rows))
	for i, r := range m.Rows {
		logRows[i] = logJSON{I: i + 1, Old: r.Old, New: r.New, Paths: r.Paths}
	}
	rawRows, _ := json.Marshal(logRows)
	part := meta.Partition(m.Repo, m.Ref)
	var generation int64
	fence := func(tx pgx.Tx) error { return s.fenceLeader(ctx, tx, m.Repo, m.Ref) }
	wrote, err := s.withEventBy(ctx, fence, part, func(tx pgx.Tx, seq int64) (bool, error) {
		err := tx.QueryRow(ctx, `
			WITH lease AS (SELECT 1 FROM land_leases WHERE repo = $1 AND ref = $2 AND owner = $3 AND lease_until > $4 FOR SHARE),
			cur AS (
				SELECT commit_sha FROM refs WHERE repo = $1 AND name = $2 AND commit_sha = $5 AND EXISTS (SELECT 1 FROM lease) FOR UPDATE),
			moved AS (
				UPDATE refs SET commit_sha = $6, generation = nextval('ref_generation'), updated_at = now()
				FROM cur WHERE refs.repo = $1 AND refs.name = $2 RETURNING refs.generation),
			ev AS (
				INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind)
				SELECT $7::int, $8::bigint, $1::text, $2::text, $5::text, $6::text, moved.generation, $9::text FROM moved RETURNING 1),
			head AS (
				INSERT INTO land_heads (repo, ref, n) SELECT $1, $2, $10::bigint FROM moved
				ON CONFLICT (repo, ref) DO UPDATE SET n = land_heads.n + EXCLUDED.n RETURNING n),
			logged AS (
				INSERT INTO land_log (repo, ref, n, old_tip, new_tip, paths)
				SELECT $1, $2, head.n - $10::bigint + r.i, r.old, r.new, NULLIF(r.paths, 'null'::jsonb)
				FROM head, jsonb_to_recordset($11::jsonb) AS r(i bigint, old text, new text, paths jsonb)
				WHERE head.n - $10::bigint + r.i > head.n - $12::bigint RETURNING 1),
			pruned AS (
				DELETE FROM land_log WHERE repo = $1 AND ref = $2 AND n <= (SELECT n FROM head) - $12::bigint RETURNING 1),
			ended AS (
				UPDATE land_queue q SET state = 'done', result = r.result, done_at = $4, generation = CASE WHEN r.landed THEN (SELECT generation FROM moved) END
				FROM jsonb_to_recordset($13::jsonb) AS r(id text, result text, landed boolean)
				WHERE q.repo = $1 AND q.id = r.id AND q.state <> 'done' AND EXISTS (SELECT 1 FROM moved) RETURNING 1)
			SELECT generation FROM moved`,
			m.Repo, m.Ref, owner, now, m.Old, m.New, part, seq, m.Kind, int64(len(m.Rows)), string(rawRows), m.Retain(), string(doneRows(m.Results))).Scan(&generation)
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if err := applyNumbering(ctx, tx, m.Repo, m.Ref, m.New, part, seq, m.Num); err != nil {
			return false, err
		}
		for _, r := range m.Results {
			if r.Landed && r.Actor != nil {
				if err := insertAudit(ctx, tx, meta.LandAudit(m.Repo, m.Ref, *r.Actor)); err != nil {
					return false, err
				}
			}
		}
		return true, nil
	})
	if err != nil {
		return meta.Ref{}, opErr("land ref", err)
	}
	if wrote {
		return s.numbered(ctx, meta.Ref{Name: m.Ref, Commit: m.New, Generation: generation}, m.Repo, m.Num), nil
	}
	if err := sqlcore.LandLeaseLost(ctx, s.probe(), m.Repo, m.Ref, owner, now); err != nil {
		return meta.Ref{}, err
	}
	return meta.Ref{}, sqlcore.RefConflict(ctx, s.probe(), m.Repo, m.Ref)
}

func (s *Store) FinishLands(ctx context.Context, repo, ref, owner string, now time.Time, results []meta.LandDone) error {
	var held bool
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `
			WITH lease AS (SELECT 1 FROM land_leases WHERE repo = $1 AND ref = $2 AND owner = $3 AND lease_until > $4 FOR SHARE),
			ended AS (
				UPDATE land_queue q SET state = 'done', result = r.result, done_at = $4
				FROM jsonb_to_recordset($5::jsonb) AS r(id text, result text, landed boolean)
				WHERE q.repo = $1 AND q.id = r.id AND q.state <> 'done' AND EXISTS (SELECT 1 FROM lease) RETURNING 1)
			SELECT EXISTS (SELECT 1 FROM lease)`, repo, ref, owner, now, string(doneRows(results))).Scan(&held)
	}, repo)
	if err != nil {
		return opErr("finish lands", err)
	}
	if !held {
		return meta.ErrLeaseHeld
	}
	return nil
}

func (s *Store) LandLogSince(ctx context.Context, repo, ref, base string, limit int) ([]meta.LandLogRow, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT old_tip, new_tip, paths FROM land_log WHERE repo = $1 AND ref = $2 AND n >= GREATEST(
			(SELECT max(n) + 1 FROM land_log WHERE repo = $1 AND ref = $2 AND new_tip = $3),
			(SELECT max(n) FROM land_log WHERE repo = $1 AND ref = $2 AND old_tip = $3))
		ORDER BY n LIMIT $4`, repo, ref, base, limit+1)
	if err != nil {
		return nil, fmt.Errorf("postgres: read land log: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (meta.LandLogRow, error) {
		var row meta.LandLogRow
		var raw []byte
		if err := r.Scan(&row.Old, &row.New, &raw); err != nil {
			return row, err
		}
		if raw != nil {
			err := json.Unmarshal(raw, &row.Paths)
			return row, err
		}
		return row, nil
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: read land log: %w", err)
	}
	if len(out) > limit {
		return nil, nil
	}
	return out, nil
}

func (s *Store) AckLand(ctx context.Context, repo, id string) error {
	var acked bool
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE land_queue SET acked = true, result = '' WHERE repo = $1 AND id = $2 AND state = 'done'`, repo, id)
		acked = tag.RowsAffected() > 0
		return err
	}, repo)
	if err != nil {
		return opErr("ack land", err)
	}
	if acked {
		return nil
	}
	return sqlcore.AckLandLost(ctx, s.probe(), repo, id)
}

func (s *Store) PruneLands(ctx context.Context, before time.Time) error {
	if _, err := s.Pool.Exec(ctx, `DELETE FROM land_queue WHERE state = 'done' AND done_at < $1`, before); err != nil {
		return fmt.Errorf("postgres: prune lands: %w", err)
	}
	return nil
}
