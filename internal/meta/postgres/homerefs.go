package postgres

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) SetHomeGuards(ctx context.Context, repo, homeID string, g meta.HomeGuards, e meta.AuditEntry) error {
	return homeErr("set home guards", s.fenced(ctx, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE repos SET home_guards = $2 WHERE 'native:' || path = $1 AND path = substr($1, 8) AND home IS NOT NULL AND COALESCE(home_id, '') = $3`, repo, sqlcore.EncodeGuards(&g), homeID)
		if pgErr := (*pgconn.PgError)(nil); errors.As(err, &pgErr) {
			return cmp.Or(sqlcore.GuardsRefused(pgErr.ConstraintName), err)
		}
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			h, err := homeState(ctx, tx, repo)
			return sqlcore.Refused(err, h.Guarded(homeID), meta.ErrHomeChanged)
		}
		if err := endMark(ctx, tx, repo); err != nil {
			return err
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

func (s *Store) AddHomeRefs(ctx context.Context, repo, homeID string, commits map[string]string) (int, error) {
	names := slices.Sorted(maps.Keys(commits))
	list := make([]string, len(names))
	for i, name := range names {
		list[i] = commits[name]
	}
	n := 0
	err := homeErr("add home refs", s.fenced(ctx, func(tx pgx.Tx) error {
		if _, err := homedAs(ctx, tx, repo, homeID); err != nil {
			return err
		}
		if err := endMark(ctx, tx, repo); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO home_refs (repo, name, commit_sha) SELECT $1, * FROM unnest($2::text[], $3::text[]) ON CONFLICT (repo, name) DO NOTHING`, repo, names, list)
		n = int(tag.RowsAffected())
		return err
	}, repo))
	return n, err
}

// homed returns the stored guards and the home ID of a repository with a home elsewhere. Its lock keeps a change of the guards out until
// the end of tx, so no move under the old guards commits after the change.
func homed(ctx context.Context, tx pgx.Tx, repo string) (guards, id string, err error) {
	err = tx.QueryRow(ctx, `SELECT COALESCE(home_guards, ''), COALESCE(home_id, '') FROM repos WHERE path = substr($1, 8) AND 'native:' || path = $1 AND home IS NOT NULL AND home_kid IS NULL FOR SHARE`, repo).Scan(&guards, &id)
	if errors.Is(err, pgx.ErrNoRows) {
		err = meta.ErrNotFound
	}
	return guards, id, err
}

func homedAs(ctx context.Context, tx pgx.Tx, repo, homeID string) (guards string, err error) {
	guards, id, err := homed(ctx, tx, repo)
	if err == nil {
		err = sqlcore.Homed(true, id, homeID)
	}
	return guards, err
}

func (s *Store) MoveHomeRef(ctx context.Context, m meta.HomeRefMove) error {
	return homeErr("move home ref", s.fenced(ctx, func(tx pgx.Tx) error {
		guards, err := homedAs(ctx, tx, m.Repo, m.HomeID)
		if err != nil {
			return err
		}
		if err := endMark(ctx, tx, m.Repo); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE home_refs SET commit_sha = $4 WHERE repo = $1 AND name = $2 AND commit_sha = $3 AND $5`, m.Repo, m.Name, m.Old, m.Commit, m.Under == nil || guards == sqlcore.EncodeGuards(m.Under))
		if err != nil || tag.RowsAffected() > 0 {
			return err
		}
		var current string
		if err := tx.QueryRow(ctx, readHomeRef, m.Repo, m.Name).Scan(&current); err != nil {
			return err
		}
		return &meta.HomeRefConflict{Current: current}
	}, m.Repo))
}

func (s *Store) AcceptHomeRef(ctx context.Context, m meta.HomeRefMove, e meta.AuditEntry) error {
	return s.alone(ctx, "accept home ref", m.Repo, func(tx pgx.Tx, h sqlcore.HomeState) error {
		if err := h.Guarded(m.HomeID); err != nil {
			return err
		}
		var current string
		if err := tx.QueryRow(ctx, `SELECT COALESCE(NULLIF((SELECT commit_sha FROM home_refs WHERE repo = $1 AND name = $2), ''), (SELECT commit_sha FROM refs WHERE repo = $1 AND name = $2 AND $3), '')`, m.Repo, m.Name, h.Kid != "").Scan(&current); err != nil {
			return err
		}
		if current != m.Old {
			return &meta.HomeRefConflict{Current: current}
		}
		if err := endMark(ctx, tx, m.Repo); err != nil {
			return err
		}
		st := sqlcore.Stmt{SQL: `INSERT INTO home_refs (repo, name, commit_sha) VALUES ($1, $2, $3) ON CONFLICT (repo, name) DO UPDATE SET commit_sha = EXCLUDED.commit_sha`, Args: []any{m.Repo, m.Name, m.Commit}}
		if m.Commit == "" && h.Kid == "" {
			st = sqlcore.Stmt{SQL: `DELETE FROM home_refs WHERE repo = $1 AND name = $2`, Args: []any{m.Repo, m.Name}}
		}
		if _, err := tx.Exec(ctx, st.SQL, st.Args...); err != nil {
			return err
		}
		return insertAudit(ctx, tx, e)
	})
}

func (s *Store) ReplacedRefs(ctx context.Context, repo string, after meta.ReplacedRef, limit int) ([]meta.ReplacedRef, error) {
	rows, err := s.Pool.Query(ctx, `SELECT kind, name, commit_sha, at FROM replaced_refs WHERE repo = $1 AND (kind COLLATE "C", name COLLATE "C") > ($2, $3) ORDER BY kind COLLATE "C", name COLLATE "C" LIMIT $4`, repo, after.Kind, after.Name, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres: list replaced refs: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (r meta.ReplacedRef, err error) {
		return r, row.Scan(&r.Kind, &r.Name, &r.Commit, &r.At)
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: list replaced refs: %w", err)
	}
	return out, nil
}

func (s *Store) HomeTips(ctx context.Context, repo string, names ...string) ([]meta.HomeTip, error) {
	rows, err := s.Pool.Query(ctx, `SELECT name, commit_sha, generation, seen_at, gone_at FROM home_tips WHERE repo = $1 AND (COALESCE(cardinality($2::text[]), 0) = 0 OR name = ANY($2))`, repo, names)
	if err != nil {
		return nil, fmt.Errorf("postgres: list home tips: %w", err)
	}
	tips, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (t meta.HomeTip, err error) {
		var gone *time.Time
		if err = row.Scan(&t.Name, &t.Commit, &t.Generation, &t.SeenAt, &gone); gone != nil {
			t.GoneAt = *gone
		}
		return t, err
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: list home tips: %w", err)
	}
	return tips, nil
}

func (s *Store) AddHomeTips(ctx context.Context, repo, homeID string, tips []meta.HomeTip) error {
	return s.writeTips(ctx, "add home tips", `INSERT INTO home_tips (repo, name, commit_sha, generation) SELECT $1, * FROM unnest($2::text[], $3::text[], $4::bigint[])
		ON CONFLICT (repo, name) DO UPDATE SET commit_sha = EXCLUDED.commit_sha, generation = EXCLUDED.generation, seen_at = EXCLUDED.seen_at, gone_at = NULL
		WHERE EXCLUDED.generation > home_tips.generation`, repo, homeID, tips)
}

func (s *Store) EndHomeTips(ctx context.Context, repo, homeID string, tips []meta.HomeTip) error {
	return s.writeTips(ctx, "end home tips", `UPDATE home_tips h SET gone_at = now() FROM unnest($2::text[], $3::text[], $4::bigint[]) AS t(name, sha, generation)
		WHERE h.repo = $1 AND h.name = t.name AND h.generation = t.generation AND h.gone_at IS NULL`, repo, homeID, tips)
}

// writeTips takes the rows in the order of their names, so two writers never wait for each other.
func (s *Store) writeTips(ctx context.Context, op, sql, repo, homeID string, tips []meta.HomeTip) error {
	tips = slices.SortedFunc(slices.Values(tips), func(a, b meta.HomeTip) int { return strings.Compare(a.Name, b.Name) })
	names, commits, generations := make([]string, len(tips)), make([]string, len(tips)), make([]int64, len(tips))
	for i, t := range tips {
		names[i], commits[i], generations[i] = t.Name, t.Commit, t.Generation
	}
	return homeErr(op, s.fenced(ctx, func(tx pgx.Tx) error {
		if _, err := homedAs(ctx, tx, repo, homeID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, sql, repo, names, commits, generations)
		return err
	}, repo))
}

func homeErr(op string, err error) error {
	var conflict *meta.HomeRefConflict
	if errors.Is(err, meta.ErrNotFound) || errors.Is(err, meta.ErrHomeClosed) || errors.Is(err, meta.ErrHomeOpening) || errors.Is(err, meta.ErrHomeChanged) || errors.As(err, &conflict) {
		return err
	}
	return opErr(op, err)
}
