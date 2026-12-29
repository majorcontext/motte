package postgres

import (
	"cmp"
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

const (
	homeColumns = `EXISTS (SELECT 1 FROM repo_deletions WHERE repo = $1), r.path IS NOT NULL, COALESCE(r.home, ''), COALESCE(r.home_kid, ''), COALESCE(r.home_id, ''), r.home_opening IS NOT NULL, COALESCE(r.reopen_until > clock_timestamp(), false)`
	homeRow     = `(SELECT) one LEFT JOIN repos r ON r.path = substr($1, 8) AND 'native:' || r.path = $1`
)

func homeState(ctx context.Context, q querier, repo string) (h sqlcore.HomeState, err error) {
	err = q.QueryRow(ctx, `SELECT `+homeColumns+` FROM `+homeRow, repo).Scan(&h.Deleted, &h.Found, &h.Home, &h.Kid, &h.ID, &h.Opening, &h.Permitted)
	return h, err
}

// alone runs fn after every write of a ref of repo that is in flight, and before the next one, wherever its home is.
func (s *Store) alone(ctx context.Context, op, repo string, fn func(tx pgx.Tx, h sqlcore.HomeState) error) error {
	fence := func(ctx context.Context, tx pgx.Tx, repo string) error {
		return lockRepoIdentity(ctx, tx, lockKey(repo), false)
	}
	err := s.fencedBy(ctx, fence, func(tx pgx.Tx) error {
		h, err := homeState(ctx, tx, repo)
		if err != nil {
			return err
		}
		return fn(tx, h)
	}, repo)
	var conflict *meta.HomeRefConflict
	if errors.As(err, &conflict) {
		return err
	}
	for _, known := range []error{meta.ErrNotFound, meta.ErrMoveDiffers, meta.ErrHoldLost, meta.ErrLandsOpen, meta.ErrRefsMoved, meta.ErrHomeHere, meta.ErrClosedToOther, meta.ErrHomeChanged, meta.ErrHomeOpening, meta.ErrNoPermit, meta.ErrMarkOver} {
		if errors.Is(err, known) {
			return err
		}
	}
	return opErr(op, err)
}

func (s *Store) CloseHome(ctx context.Context, c meta.HomeClose, e meta.AuditEntry) error {
	names, commits, generations := refColumns(c.Refs)
	return s.alone(ctx, "close home", c.Repo, func(tx pgx.Tx, h sqlcore.HomeState) error {
		var moves string
		var held, idle, same bool
		if err := tx.QueryRow(ctx, `WITH given AS (SELECT * FROM unnest($4::text[], $5::text[], $6::bigint[])),
			stored AS (SELECT name, commit_sha, generation FROM refs WHERE repo = $1)
			SELECT COALESCE((SELECT COALESCE(kid, '') FROM repo_moves WHERE repo = $1), $7),
				EXISTS (SELECT 1 FROM repo_moves WHERE repo = $1 AND kid = $2 AND hold_token = $3 AND hold_until > clock_timestamp()),
				NOT EXISTS (SELECT 1 FROM land_queue WHERE repo = $1 AND state <> 'done'),
				NOT EXISTS (TABLE stored EXCEPT TABLE given) AND NOT EXISTS (TABLE given EXCEPT TABLE stored)`,
			c.Repo, c.Kid, c.Token, names, commits, generations, sqlcore.NoMove).Scan(&moves, &held, &idle, &same); err != nil {
			return err
		}
		if h.Deleted || !h.Found || h.Home != "" || h.ID != c.HomeID || !held || !idle || !same {
			return sqlcore.CloseRefused(h, c, moves, held, idle)
		}
		if _, err := tx.Exec(ctx, `WITH refs AS (DELETE FROM repo_move_refs WHERE repo = $1), move AS (DELETE FROM repo_moves WHERE repo = $1 RETURNING home)
			UPDATE repos SET home = move.home, home_kid = $2, home_id = $3 FROM move WHERE path = substr($1, 8)`, c.Repo, c.Kid, meta.NewHomeID()); err != nil {
			return err
		}
		return insertAudit(ctx, tx, e)
	})
}

func refColumns(refs []meta.Ref) (names, commits []string, generations []int64) {
	names, commits, generations = make([]string, len(refs)), make([]string, len(refs)), make([]int64, len(refs))
	for i, r := range refs {
		names[i], commits[i], generations[i] = r.Name, r.Commit, r.Generation
	}
	return names, commits, generations
}

func (s *Store) ClosedHome(ctx context.Context, repo, kid string) (meta.ClosedHome, error) {
	return s.lastHome(ctx, repo, func(h sqlcore.HomeState) error { return h.Closed(kid) })
}

func (s *Store) OpeningHome(ctx context.Context, repo, homeID string) (meta.ClosedHome, error) {
	return s.lastHome(ctx, repo, func(h sqlcore.HomeState) error { return h.Opens(homeID) })
}

func (s *Store) OpenPermit(ctx context.Context, repo, kid string) (string, string, error) {
	h, err := homeState(ctx, s.Pool, repo)
	if err == nil {
		err = h.Receives(kid)
	}
	return h.Home, h.ID, closedErr("read open permit", err)
}

func (s *Store) PermitOpen(ctx context.Context, p meta.HomePermit, e meta.AuditEntry) error {
	return s.alone(ctx, "permit open", p.Repo, func(tx pgx.Tx, h sqlcore.HomeState) error {
		if err := h.Permits(p); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE repos SET reopen_until = clock_timestamp() + $2 * interval '1 microsecond' WHERE path = substr($1, 8)`, p.Repo, p.For.Microseconds()); err != nil {
			return err
		}
		return insertAudit(ctx, tx, e)
	})
}

func (s *Store) FinishOpen(ctx context.Context, repo, homeID string) error {
	return s.alone(ctx, "finish open", repo, func(tx pgx.Tx, h sqlcore.HomeState) error {
		if err := h.Opens(homeID); err != nil {
			if h.Finished(homeID) == nil {
				return nil
			}
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE repos SET home_guards = home_opening::jsonb->>'guards', home_opening = NULL WHERE path = substr($1, 8)`, repo)
		return err
	})
}

func (s *Store) lastHome(ctx context.Context, repo string, may func(sqlcore.HomeState) error) (meta.ClosedHome, error) {
	out, err := sqlcore.ReadClosed(may, func() (h sqlcore.HomeState, r meta.RefRules, generation int64, err error) {
		err = s.Pool.QueryRow(ctx, `SELECT `+homeColumns+`, p.patterns, p.fixed, (SELECT last_value FROM ref_generation)
			FROM `+homeRow+` LEFT JOIN protected_refs p ON p.repo = $1`, repo).Scan(&h.Deleted, &h.Found, &h.Home, &h.Kid, &h.ID, &h.Opening, &h.Permitted, &r.Protected, &r.Fixed, &generation)
		return h, r, generation, err
	}, func() ([]meta.Ref, error) { return storedRefs(ctx, s.Pool, repo) })
	return out, closedErr("read closed home", err)
}

func closedErr(op string, err error) error {
	if errors.Is(err, meta.ErrNotFound) || errors.Is(err, meta.ErrHomeHere) || errors.Is(err, meta.ErrClosedToOther) || errors.Is(err, meta.ErrHomeChanged) || errors.Is(err, meta.ErrHomeOpening) || errors.Is(err, meta.ErrNoPermit) {
		return err
	}
	return opErr(op, err)
}

func storedRefs(ctx context.Context, q interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}, repo string) ([]meta.Ref, error) {
	rows, err := q.Query(ctx, `SELECT name, commit_sha, generation FROM refs WHERE repo = $1 ORDER BY name COLLATE "C"`, repo)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (ref meta.Ref, err error) {
		return ref, r.Scan(&ref.Name, &ref.Commit, &ref.Generation)
	})
}

func (s *Store) RekeyClosed(ctx context.Context, k meta.HomeRekey, e meta.AuditEntry) error {
	return s.alone(ctx, "rekey closed home", k.Repo, func(tx pgx.Tx, h sqlcore.HomeState) error {
		if err := h.Rekeys(k); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE repos SET home_kid = $2, reopen_until = NULL WHERE path = substr($1, 8)`, k.Repo, k.Next); err != nil {
			return err
		}
		return insertAudit(ctx, tx, e)
	})
}

// generationStep bounds the generations that one statement takes.
const generationStep = 1_000_000

// passGeneration takes generations until the last one is at least floor. setval could put the sequence behind a number
// that another writer took meanwhile, so nothing sets it. It takes one at least: a new sequence shows the first number
// as its last one before it gives it.
func (s *Store) passGeneration(ctx context.Context, floor int64) error {
	for take, last := int64(1), int64(0); take > 0; take = min(floor-last, generationStep) {
		if err := s.Pool.QueryRow(ctx, `SELECT max(nextval('ref_generation')) FROM generate_series(1, $1::bigint)`, take).Scan(&last); err != nil {
			return err
		}
	}
	return nil
}

// MarkHome waits in alone for each write of an accepted commit or of the guards that began before it: MoveHomeRef,
// AddHomeRefs and SetHomeGuards hold the identity lock shared from their first statement, and AcceptHomeRef holds it alone.
// Without that a write whose DELETE found no mark yet could commit after the caller read.
func (s *Store) MarkHome(ctx context.Context, repo, homeID string) (string, error) {
	mark := meta.NewHomeMark()
	return mark, s.alone(ctx, "mark home", repo, func(tx pgx.Tx, h sqlcore.HomeState) error {
		if err := h.Marks(homeID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO home_marks (repo, mark) VALUES ($1, $2) ON CONFLICT (repo) DO UPDATE SET mark = EXCLUDED.mark`, repo, mark)
		return err
	})
}

// endMark runs after the row lock of repos and before a write of home_refs. The units that share the identity lock meet at
// these rows, so another order in one of them is a deadlock with the others. The units that hold the identity lock alone
// meet none of them, and a purge begins only after the tombstone, which refuses them all.
func endMark(ctx context.Context, tx pgx.Tx, repo string) error {
	_, err := tx.Exec(ctx, `DELETE FROM home_marks WHERE repo = $1`, repo)
	return err
}

func (s *Store) OpenHome(ctx context.Context, o meta.HomeOpen, e meta.AuditEntry) error {
	h, err := homeState(ctx, s.Pool, o.Repo)
	if err == nil && h.Opened(o) {
		return nil
	}
	if err == nil {
		err = h.Away(o)
	}
	if err == nil {
		err = s.passGeneration(ctx, o.Generation)
	}
	if err != nil {
		return closedErr("open home", err)
	}
	return s.alone(ctx, "open home", o.Repo, func(tx pgx.Tx, h sqlcore.HomeState) error {
		if h.Opened(o) {
			return nil
		}
		if err := h.Away(o); err != nil {
			return err
		}
		var marked bool
		if err := tx.QueryRow(ctx, `SELECT $2 = '' OR EXISTS (SELECT 1 FROM home_marks WHERE repo = $1 AND mark = $2)`, o.Repo, o.Mark).Scan(&marked); err != nil || !marked {
			return cmp.Or(err, meta.ErrMarkOver)
		}
		stored, err := storedRefs(ctx, tx, o.Repo)
		if err != nil {
			return err
		}
		for _, st := range []sqlcore.Stmt{
			{SQL: `DELETE FROM replaced_refs WHERE repo = $1`, Args: []any{o.Repo}},
			{SQL: `INSERT INTO replaced_refs (repo, kind, name, commit_sha, at)
				SELECT repo, 'stored', name, commit_sha, now() FROM refs WHERE repo = $1 AND ($2 = '' OR NOT starts_with(name, $2))
				UNION ALL SELECT repo, 'accepted', name, commit_sha, now() FROM home_refs WHERE repo = $1
				UNION ALL SELECT repo, 'tip', name, commit_sha, seen_at FROM home_tips WHERE repo = $1`, Args: []any{o.Repo, o.Keep}},
		} {
			if _, err := tx.Exec(ctx, st.SQL, st.Args...); err != nil {
				return err
			}
		}
		if err := openRefs(ctx, tx, o.Repo, sqlcore.PlanOpen(o, stored)); err != nil {
			return err
		}
		for _, st := range []sqlcore.Stmt{
			{SQL: `INSERT INTO protected_refs (repo, patterns, fixed) VALUES ($1, $2, $3) ON CONFLICT (repo) DO UPDATE SET patterns = EXCLUDED.patterns, fixed = EXCLUDED.fixed`,
				Args: []any{o.Repo, append([]string{}, o.Rules.Protected...), append([]string{}, o.Rules.Fixed...)}},
			{SQL: `DELETE FROM home_refs WHERE repo = $1`, Args: []any{o.Repo}},
			{SQL: `DELETE FROM home_tips WHERE repo = $1`, Args: []any{o.Repo}},
			{SQL: `UPDATE repos SET home = NULL, home_guards = NULL, home_kid = NULL, reopen_until = NULL, home_id = $2 WHERE path = substr($1, 8)`, Args: []any{o.Repo, cmp.Or(o.NextID, meta.NewHomeID())}},
		} {
			if _, err := tx.Exec(ctx, st.SQL, st.Args...); err != nil {
				return err
			}
		}
		return insertAudit(ctx, tx, e)
	})
}

// openRefs takes the partitions in rising order and the generations after them, as every write of a ref takes one of
// each, so none of them waits for this unit while this unit waits for it.
func openRefs(ctx context.Context, tx pgx.Tx, repo string, p sqlcore.OpenRefs) error {
	n := len(p.Moves)
	names, olds, news := make([]string, n), make([]string, n), make([]string, n)
	parts, seqs, generations := make([]int32, n), make([]int64, n), make([]int64, n)
	for i, m := range p.Moves {
		names[i], olds[i], news[i], parts[i], generations[i] = m.Name, m.Old, m.New, int32(m.Partition), m.Generation
	}
	next := map[int32]int64{}
	rows, err := tx.Query(ctx, `SELECT partition, seq FROM event_partitions WHERE partition = ANY($1) ORDER BY partition FOR UPDATE`, parts)
	if err != nil {
		return err
	}
	var part int32
	var seq int64
	if _, err := pgx.ForEachRow(rows, []any{&part, &seq}, func() error { next[part] = seq; return nil }); err != nil {
		return err
	}
	for i, p := range parts {
		next[p]++
		seqs[i] = next[p]
	}
	refNames, commits, _ := refColumns(p.Refs)
	gone := p.Gone()
	stmts := []sqlcore.Stmt{
		{SQL: `WITH moved AS (
				INSERT INTO refs (repo, name, commit_sha, generation) SELECT $1, name, sha, nextval('ref_generation') FROM unnest($2::text[], $3::text[]) AS r(name, sha)
				ON CONFLICT (repo, name) DO UPDATE SET commit_sha = EXCLUDED.commit_sha, generation = EXCLUDED.generation, updated_at = now()
				RETURNING name, generation)
			INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind)
			SELECT e.part, e.seq, $1, e.name, e.old, e.new, COALESCE(moved.generation, e.generation), $10
			FROM unnest($4::int[], $5::bigint[], $6::text[], $7::text[], $8::text[], $9::bigint[]) AS e(part, seq, name, old, new, generation) LEFT JOIN moved ON moved.name = e.name`,
			Args: []any{repo, refNames, commits, parts, seqs, names, olds, news, generations, meta.WriterOperator}},
		{SQL: `UPDATE event_partitions p SET seq = top.seq FROM (SELECT part, max(seq) AS seq FROM unnest($1::int[], $2::bigint[]) AS e(part, seq) GROUP BY part) top WHERE p.partition = top.part`, Args: []any{parts, seqs}},
		{SQL: `DELETE FROM refs WHERE repo = $1 AND name = ANY($2)`, Args: []any{repo, gone}},
	}
	for _, table := range sqlcore.RefTables {
		stmts = append(stmts, sqlcore.Stmt{SQL: `DELETE FROM ` + table + ` WHERE repo = $1 AND ref = ANY($2)`, Args: []any{repo, gone}})
	}
	for _, st := range stmts {
		if _, err := tx.Exec(ctx, st.SQL, st.Args...); err != nil {
			return fmt.Errorf("move the refs: %w", err)
		}
	}
	return nil
}

func (s *Store) ProvenCommits(ctx context.Context, repo string) ([]string, error) {
	rows, err := s.Pool.Query(ctx, `SELECT commit_sha FROM proven_commits WHERE repo = $1 ORDER BY commit_sha COLLATE "C"`, repo)
	if err != nil {
		return nil, fmt.Errorf("postgres: list proven commits: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("postgres: list proven commits: %w", err)
	}
	return out, nil
}

func (s *Store) AddProven(ctx context.Context, repo string, commits []string) error {
	return homeErr("add proven commits", s.fenced(ctx, func(tx pgx.Tx) error {
		h, err := homeState(ctx, tx, repo)
		if err == nil {
			err = h.Proves()
		}
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO proven_commits (repo, commit_sha) SELECT $1, c FROM unnest($2::text[]) AS c ORDER BY c COLLATE "C" ON CONFLICT (repo, commit_sha) DO NOTHING`, repo, commits)
		return err
	}, repo))
}
