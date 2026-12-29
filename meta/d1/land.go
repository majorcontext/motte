package d1

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

// D1 limits that bound a land. A log row keeps its paths only while their JSON is at most maxLogPaths bytes: a change
// with more is stored with no paths, as a change that touched too many, so the log never holds a value near the 2,000,000
// bytes of D1 and a batch of 256 rows stays far under the size of a Worker request. A result is a JSON outcome that names
// at most 1000 paths; one over maxResult bytes is refused. maxStatements is the statements of one D1 request.
const (
	maxLogPaths   = 256_000
	maxResult     = 1_000_000
	maxStatements = 1000
)

const landColumns = `seq, ref, base, head, kind, expect_tree, state, result, COALESCE(generation, 0), acked`

func scanLand(row Row, item *meta.LandItem) error {
	var state string
	if err := row.Scan(&item.Seq, &item.Ref, &item.Base, &item.Head, &item.Kind, &item.ExpectTree, &state, &item.Result, &item.Generation, &item.Acked); err != nil {
		return err
	}
	item.State = meta.LandState(state)
	return nil
}

// maxUnitPaths bounds the stored paths that one land request binds, and maxUnitResults the results. The Worker holds a
// request, its parsed copy and its bound values in 128 MB, so the bytes that one request binds stay small. A row past
// the budget of paths keeps none, as a row with too many paths does.
const (
	maxUnitPaths   = 2 << 20
	maxUnitResults = 8 << 20
)

// pathsParam is the stored form of the paths of a log row: JSON, or NULL for no paths or too many to keep, or when
// the rows before it used the budget of the request. It adds the bytes it keeps to used.
func pathsParam(paths []string, used *int) any {
	if paths == nil {
		return nil
	}
	raw, _ := json.Marshal(paths)
	if len(raw) > maxLogPaths || *used+len(raw) > maxUnitPaths {
		return nil
	}
	*used += len(raw)
	return string(raw)
}

// checkUnit refuses a land that D1 cannot take in one request, with the cause, before any statement runs.
func checkUnit(op string, stmts []Stmt, results []meta.LandDone) error {
	if len(stmts) > maxStatements {
		return fmt.Errorf("d1: %s needs %d statements, over the %d of one D1 request: lower the land batch size", op, len(stmts), maxStatements)
	}
	total := 0
	for _, r := range results {
		if len(r.Result) > maxResult {
			return fmt.Errorf("d1: %s: the result of land %s is %d bytes, over %d", op, r.ID, len(r.Result), maxResult)
		}
		total += len(r.Result)
	}
	if total > maxUnitResults {
		return fmt.Errorf("d1: %s: the results are %d bytes, over the %d of one D1 request: lower the land batch size", op, total, maxUnitResults)
	}
	return nil
}

func (s *Store) EnqueueLand(ctx context.Context, r meta.LandRequest, now time.Time) (meta.LandItem, error) {
	at := micros()
	res, err := s.write(ctx, "enqueue land", Q(`
		INSERT INTO land_queue (repo, id, ref, base, head, kind, expect_tree, enqueued_at, actor) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9 WHERE `+sqlcore.OwnsRefs("?1")+` AND (`+sqlcore.NotHeld("?1", "?10")+` OR EXISTS (SELECT 1 FROM land_queue WHERE repo = ?1 AND id = ?2))
		ON CONFLICT (repo, id) DO UPDATE SET id = land_queue.id
		RETURNING `+landColumns, r.Repo, r.ID, r.Ref, r.Base, r.Head, r.Kind, r.ExpectTree, now.UnixMicro(), meta.EncodeActor(r.Actor), at))
	if err != nil {
		return meta.LandItem{}, err
	}
	item := meta.LandItem{LandRequest: meta.LandRequest{ID: r.ID, Repo: r.Repo}}
	if len(res[0].Rows) == 0 {
		return meta.LandItem{}, s.refsLostOr(ctx, r.Repo, "", at, func() error { return errors.New("d1: enqueue land: no row returned") })
	}
	if err := scanLand(res[0].Rows[0], &item); err != nil {
		return meta.LandItem{}, fmt.Errorf("d1: enqueue land: %w", err)
	}
	return item, nil
}

func (s *Store) LandItem(ctx context.Context, repo, id string) (meta.LandItem, error) {
	rows, err := s.read(ctx, "read land", `SELECT `+landColumns+` FROM land_queue WHERE repo = ? AND id = ?`, repo, id)
	if err != nil {
		return meta.LandItem{}, err
	}
	if len(rows) == 0 {
		return meta.LandItem{}, meta.ErrNotFound
	}
	item := meta.LandItem{LandRequest: meta.LandRequest{ID: id, Repo: repo}}
	if err := scanLand(rows[0], &item); err != nil {
		return meta.LandItem{}, fmt.Errorf("d1: read land: %w", err)
	}
	return item, nil
}

func (s *Store) LandPending(ctx context.Context) ([]meta.LandKey, error) {
	var out []meta.LandKey
	var after meta.LandKey
	n := s.page(2000)
	for {
		page, err := s.LandPendingPage(ctx, after, n)
		if err != nil {
			return nil, err
		}
		out = append(out, page...)
		if len(page) < n {
			return out, nil
		}
		after = page[len(page)-1]
	}
}

func (s *Store) LandPendingPage(ctx context.Context, after meta.LandKey, limit int) ([]meta.LandKey, error) {
	if limit < 1 {
		return nil, nil
	}
	rows, err := s.read(ctx, "list pending lands", `
		SELECT DISTINCT repo, ref FROM land_queue WHERE state <> 'done' AND (repo > ?1 OR (repo = ?1 AND ref > ?2))
		ORDER BY repo, ref LIMIT ?3`, after.Repo, after.Ref, limit)
	if err != nil {
		return nil, err
	}
	out := make([]meta.LandKey, 0, len(rows))
	for _, row := range rows {
		var k meta.LandKey
		if err := row.Scan(&k.Repo, &k.Ref); err != nil {
			return nil, fmt.Errorf("d1: list pending lands: %w", err)
		}
		out = append(out, k)
	}
	return out, nil
}

func (s *Store) AcquireLandLease(ctx context.Context, repo, ref, owner string, now, until time.Time) (time.Time, error) {
	res, err := s.write(ctx, "acquire land lease", Q(`
		INSERT INTO land_leases (repo, ref, owner, lease_until) SELECT ?1, ?2, ?3, ?5 WHERE `+sqlcore.NotDeleted("?1")+`
		ON CONFLICT (repo, ref) DO UPDATE SET owner = ?3, lease_until = ?5
		WHERE land_leases.owner = ?3 OR land_leases.lease_until <= ?4`, repo, ref, owner, now.UnixMicro(), until.UnixMicro()))
	if err != nil {
		return time.Time{}, err
	}
	if res[0].Changes > 0 {
		return until, nil
	}
	if err := s.repoDeleted(ctx, repo); err != nil {
		return time.Time{}, err
	}
	return sqlcore.LandLeaseBusy(ctx, s.probe(), repo, ref, now)
}

func (s *Store) ReleaseLandLease(ctx context.Context, repo, ref, owner string) error {
	_, err := s.write(ctx, "release land lease", Q(sqlcore.FreeLandLease, repo, ref, owner), Q(sqlcore.QueueClaimedLands, repo, ref, owner))
	return err
}

func (s *Store) ClaimLands(ctx context.Context, repo, ref, owner string, now time.Time, limit int) ([]meta.LandItem, error) {
	res, err := s.write(ctx, "claim lands", Q(`
		UPDATE land_queue SET state = 'claimed', owner = ?3, interrupted = interrupted + (state = 'claimed' AND owner <> ?3)
		WHERE repo = ?1 AND `+sqlcore.LeaseHeld+` AND `+sqlcore.NotDeleted("?1")+` AND id IN (
			SELECT id FROM land_queue WHERE repo = ?1 AND ref = ?2 AND state <> 'done' ORDER BY seq LIMIT `+sqlcore.ClaimLimit+`)
		RETURNING id, seq, base, head, kind, expect_tree, actor, interrupted`, repo, ref, owner, now.UnixMicro(), limit, meta.LandAlone))
	if err != nil {
		return nil, err
	}
	var out []meta.LandItem
	for _, row := range res[0].Rows {
		it := meta.LandItem{LandRequest: meta.LandRequest{Repo: repo, Ref: ref}, State: meta.LandStateClaimed}
		var actor string
		if err := row.Scan(&it.ID, &it.Seq, &it.Base, &it.Head, &it.Kind, &it.ExpectTree, &actor, &it.Interrupted); err != nil {
			return nil, fmt.Errorf("d1: claim lands: %w", err)
		}
		it.Actor = meta.DecodeActor(actor)
		out = append(out, it)
	}
	if len(out) == 0 {
		return nil, s.lostOr(ctx, repo, func() error { return sqlcore.LandLeaseLost(ctx, s.probe(), repo, ref, owner, now) })
	}
	slices.SortFunc(out, func(a, b meta.LandItem) int { return int(a.Seq - b.Seq) })
	return out, nil
}

// FinishLands is one batch: each item ends only while the lease holds, and the last statement reads the lease.
func (s *Store) FinishLands(ctx context.Context, repo, ref, owner string, now time.Time, results []meta.LandDone) error {
	stmts := make([]Stmt, 0, len(results)+1)
	for _, r := range results {
		stmts = append(stmts, Q(`UPDATE land_queue SET state = 'done', result = ?5, done_at = ?4 WHERE repo = ?1 AND id = ?6 AND state <> 'done' AND `+sqlcore.NotDeleted("?1")+` AND `+sqlcore.LeaseHeld,
			repo, ref, owner, now.UnixMicro(), r.Result, r.ID))
	}
	stmts = append(stmts, Q(`SELECT `+sqlcore.LeaseHeld+`, NOT `+sqlcore.NotDeleted("?1"), repo, ref, owner, now.UnixMicro()))
	if err := checkUnit("finish lands", stmts, results); err != nil {
		return err
	}
	res, err := s.write(ctx, "finish lands", stmts...)
	if err != nil {
		return err
	}
	var held, deleted bool
	if err := scanFirst(res[len(res)-1].Rows, "finish lands", []any{&held, &deleted}); err != nil {
		return err
	}
	if deleted {
		return meta.ErrRepoDeleted
	}
	if !held {
		return meta.ErrLeaseHeld
	}
	return nil
}

// LandRef is one batch of conditional statements. Each carries the one condition applied: the event insert took its
// number in this batch. The last statement reads whether it applied, and the generation.
func (s *Store) LandRef(ctx context.Context, m meta.LandMove, owner string, now time.Time) (meta.Ref, error) {
	part := meta.Partition(m.Repo, m.Ref)
	args := []any{part, m.Repo, m.Ref, owner, now.UnixMicro(), m.Old, m.New, m.Kind, int64(len(m.Rows)), m.Retain()}
	const applied = `EXISTS (SELECT 1 FROM events WHERE partition = ?1 AND seq = (SELECT seq FROM event_partitions WHERE partition = ?1) AND generation = ` + sqlcore.NextGeneration + `)`
	stmts := []Stmt{
		Q(sqlcore.BumpGeneration),
		Q(insertEvent+`
			SELECT ?1, `+sqlcore.NextSeq("?1")+`, ?2, ?3, ?6, ?7, `+sqlcore.NextGeneration+`, ?8, ?5 FROM refs
			WHERE repo = ?2 AND name = ?3 AND commit_sha = ?6 AND `+sqlcore.LeaseOK+` AND `+sqlcore.MovesRef("?2", "?3"), args...),
		Q(sqlcore.BumpSeq, part),
		Q(`INSERT INTO land_heads (repo, ref, n) SELECT ?2, ?3, ?9 WHERE `+applied+`
			ON CONFLICT (repo, ref) DO UPDATE SET n = n + excluded.n`, args...),
	}
	stmts = append(stmts, landRows(m, part, now.UnixMicro(), applied)...)
	stmts = append(stmts, Q(`DELETE FROM land_log WHERE repo = ?2 AND ref = ?3 AND n <= (SELECT n FROM land_heads WHERE repo = ?2 AND ref = ?3) - ?10 AND `+applied, args...))
	stmts = append(stmts, positionStmts(part, m.Repo, m.Ref, m.New, m.Num)...)
	stmts = append(stmts,
		Q(`UPDATE refs SET commit_sha = ?7, generation = `+sqlcore.NextGeneration+`, updated_at = ?5 WHERE repo = ?2 AND name = ?3 AND commit_sha = ?6 AND `+applied, args...),
		Q(`SELECT `+applied+`, `+sqlcore.NextGeneration, part))
	if err := checkUnit("land ref", stmts, m.Results); err != nil {
		return meta.Ref{}, err
	}
	res, err := s.write(ctx, "land ref", stmts...)
	if err != nil {
		return meta.Ref{}, err
	}
	var ok bool
	var generation int64
	if err := scanFirst(res[len(res)-1].Rows, "land ref", []any{&ok, &generation}); err != nil {
		return meta.Ref{}, err
	}
	if ok {
		return s.numbered(ctx, meta.Ref{Name: m.Ref, Commit: m.New, Generation: generation}, m.Repo, m.Num), nil
	}
	if err := s.refsRefused(ctx, m.Repo, m.Ref); err != nil {
		return meta.Ref{}, err
	}
	if err := sqlcore.LandLeaseLost(ctx, s.probe(), m.Repo, m.Ref, owner, now); err != nil {
		return meta.Ref{}, err
	}
	return meta.Ref{}, sqlcore.RefConflict(ctx, s.probe(), m.Repo, m.Ref)
}

// landRows is one statement for the log row of each land and one for the end of each item, while applied holds.
// applied reads the partition as ?1.
func landRows(m meta.LandMove, part int, now int64, applied string) []Stmt {
	var out []Stmt
	used := 0
	for i, r := range m.Rows {
		out = append(out, Q(`INSERT INTO land_log (repo, ref, n, old_tip, new_tip, paths)
			SELECT ?2, ?3, (SELECT n FROM land_heads WHERE repo = ?2 AND ref = ?3) - ?4 + ?5, ?6, ?7, ?8 WHERE `+applied,
			part, m.Repo, m.Ref, int64(len(m.Rows)), int64(i+1), r.Old, r.New, pathsParam(r.Paths, &used)))
	}
	for _, r := range m.Results {
		out = append(out, Q(`UPDATE land_queue SET state = 'done', result = ?4, done_at = ?5, generation = CASE WHEN ?6 THEN `+sqlcore.NextGeneration+` END
			WHERE repo = ?2 AND id = ?3 AND state <> 'done' AND `+applied, part, m.Repo, r.ID, r.Result, now, r.Landed))
		if r.Landed && r.Actor != nil {
			e := meta.LandAudit(m.Repo, m.Ref, *r.Actor)
			a := e.Actor
			out = append(out, Q(sqlcore.LandAuditInsert+applied, part, e.ID, now, e.Route, e.Repo, e.Ref, e.Result,
				a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID))
		}
	}
	return out
}

// landLogPageBytes bounds the stored paths that one page of the land log reads, so a response stays far under the cap
// of the client, whatever the paths of the rows hold.
const landLogPageBytes = 1_000_000

// LandLogSince plans the read with the row numbers and sizes only, and answers none when the rows after the base are more
// than limit. It then reads the rows in pages of at most landLogPageBytes of paths. A prune between the pages leaves a
// gap, which the read reports as none, as for a base that no row holds.
func (s *Store) LandLogSince(ctx context.Context, repo, ref, base string, limit int) ([]meta.LandLogRow, error) {
	plan, err := s.read(ctx, "plan land log", `
		SELECT n, COALESCE(length(CAST(paths AS BLOB)), 0) FROM land_log WHERE repo = ?1 AND ref = ?2 AND n >= COALESCE(max(
			(SELECT max(n) + 1 FROM land_log WHERE repo = ?1 AND ref = ?2 AND new_tip = ?3),
			(SELECT max(n) FROM land_log WHERE repo = ?1 AND ref = ?2 AND old_tip = ?3)), (SELECT max(n) + 1 FROM land_log WHERE repo = ?1 AND ref = ?2 AND new_tip = ?3), (SELECT max(n) FROM land_log WHERE repo = ?1 AND ref = ?2 AND old_tip = ?3))
		ORDER BY n LIMIT ?4`, repo, ref, base, limit+1)
	if err != nil {
		return nil, err
	}
	if len(plan) > limit || len(plan) == 0 {
		return nil, nil
	}
	var out []meta.LandLogRow
	for from := 0; from < len(plan); {
		to, size := from, 0
		var first, last int64
		for ; to < len(plan); to++ {
			var n, bytes int64
			if err := plan[to].Scan(&n, &bytes); err != nil {
				return nil, fmt.Errorf("d1: plan land log: %w", err)
			}
			if to > from && size+int(bytes) > landLogPageBytes {
				break
			}
			if to == from {
				first = n
			}
			last, size = n, size+int(bytes)
		}
		rows, err := s.read(ctx, "read land log", `SELECT old_tip, new_tip, paths FROM land_log WHERE repo = ? AND ref = ? AND n BETWEEN ? AND ? ORDER BY n`, repo, ref, first, last)
		if err != nil {
			return nil, err
		}
		if len(rows) != to-from {
			return nil, nil
		}
		for _, row := range rows {
			var r meta.LandLogRow
			var raw sql.NullString
			if err := row.Scan(&r.Old, &r.New, &raw); err != nil {
				return nil, fmt.Errorf("d1: read land log: %w", err)
			}
			if raw.Valid {
				if err := json.Unmarshal([]byte(raw.String), &r.Paths); err != nil {
					return nil, fmt.Errorf("d1: read land log: %w", err)
				}
			}
			out = append(out, r)
		}
		from = to
	}
	return out, nil
}

func (s *Store) AckLand(ctx context.Context, repo, id string) error {
	res, err := s.write(ctx, "ack land", Q(`UPDATE land_queue SET acked = 1, result = '' WHERE repo = ?1 AND id = ?2 AND state = 'done' AND `+sqlcore.NotDeleted("?1"), repo, id))
	if err != nil {
		return err
	}
	if res[0].Changes > 0 {
		return nil
	}
	return s.lostOr(ctx, repo, func() error { return sqlcore.AckLandLost(ctx, s.probe(), repo, id) })
}

func (s *Store) PruneLands(ctx context.Context, before time.Time) error {
	_, err := s.write(ctx, "prune lands", Q(`DELETE FROM land_queue WHERE state = 'done' AND done_at < ?`, before.UnixMicro()))
	return err
}
