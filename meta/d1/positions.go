package d1

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/majorcontext/motte/internal/meta/sqlcore"
	"github.com/majorcontext/motte/meta"
)

func positionStmts(part int, repo, ref, newSha string, num meta.Numbering) []Stmt {
	var out []Stmt
	for _, st := range sqlcore.PositionStmts(part, repo, ref, newSha, num) {
		out = append(out, Q(st.SQL, st.Args...))
	}
	return out
}

// numbered sets Position of a ref that a unit with num moved to the position that the unit gave its commit.
func (s *Store) numbered(ctx context.Context, r meta.Ref, repo string, num meta.Numbering) meta.Ref {
	if num.Size() > 0 {
		r.Position, _ = s.PositionOf(ctx, repo, r.Name, r.Commit)
	}
	return r
}

func (s *Store) PositionTop(ctx context.Context, repo, ref string) (meta.Top, error) {
	var t meta.Top
	err := s.readOne(ctx, "read position top", []any{&t.N, &t.Sha}, `SELECT n, sha FROM commit_positions WHERE repo = ?1 AND ref = ?2 ORDER BY n DESC LIMIT 1`, repo, ref)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.Top{}, nil
	}
	return t, err
}

func (s *Store) CommitAt(ctx context.Context, repo, ref string, n int64) (string, error) {
	var sha string
	err := s.readOne(ctx, "read commit at position", []any{&sha}, `SELECT sha FROM commit_positions WHERE repo = ?1 AND ref = ?2 AND n = ?3`, repo, ref, n)
	return sha, notFound(err)
}

func (s *Store) PositionOf(ctx context.Context, repo, ref, sha string) (int64, error) {
	var n int64
	err := s.readOne(ctx, "read position", []any{&n}, `SELECT n FROM commit_positions WHERE repo = ?1 AND ref = ?2 AND sha = ?3`, repo, ref, sha)
	return n, notFound(err)
}

func (s *Store) PositionBranch(ctx context.Context, repo, ref string) (meta.Branch, error) {
	var b meta.Branch
	err := s.readOne(ctx, "read position branch", []any{&b.Ref, &b.N}, `SELECT from_ref, from_n FROM position_branches WHERE repo = ?1 AND ref = ?2`, repo, ref)
	return b, notFound(err)
}

func notFound(err error) error {
	if errors.Is(err, sql.ErrNoRows) {
		return meta.ErrNotFound
	}
	return err
}

func (s *Store) StagePositions(ctx context.Context, repo, ref, stage string, from int64, shas []string, now time.Time) error {
	raw, _ := json.Marshal(shas)
	res, err := s.write(ctx, "stage positions", Q(`
		INSERT INTO commit_positions_stage (repo, ref, stage, i, sha, staged_at)
		SELECT ?1, ?2, ?3, ?4 + j.key, j.value, ?6 FROM json_each(?5) j WHERE `+sqlcore.NotDeleted("?1")+`
		ON CONFLICT (repo, ref, stage, i) DO NOTHING`, repo, ref, stage, from, string(raw), now.UnixMicro()))
	if err != nil {
		return err
	}
	if res[0].Changes == 0 && len(shas) > 0 {
		return s.repoDeleted(ctx, repo)
	}
	return nil
}

func (s *Store) AppendPositions(ctx context.Context, repo, ref, owner string, now time.Time, after string, shas []string) (bool, error) {
	raw, _ := json.Marshal(shas)
	base, cond := `(SELECT n FROM commit_positions WHERE repo = ?1 AND ref = ?2 AND sha = ?5)`, `b.n = (SELECT MAX(n) FROM commit_positions WHERE repo = ?1 AND ref = ?2)`
	if after == "" {
		base, cond = `0`, `NOT EXISTS (SELECT 1 FROM commit_positions WHERE repo = ?1 AND ref = ?2)`
	}
	res, err := s.write(ctx, "append positions", Q(`
		INSERT INTO commit_positions (repo, ref, n, sha)
		SELECT ?1, ?2, b.n + j.key + 1, j.value FROM (SELECT `+base+` AS n) b, json_each(?6) j
		WHERE `+sqlcore.LeaseHeld+` AND `+sqlcore.NotDeleted("?1")+` AND `+cond, repo, ref, owner, now.UnixMicro(), after, string(raw)))
	if err != nil {
		return false, err
	}
	if res[0].Changes > 0 || len(shas) == 0 {
		return res[0].Changes > 0, nil
	}
	return false, s.lostOr(ctx, repo, func() error { return sqlcore.LandLeaseLost(ctx, s.probe(), repo, ref, owner, now) })
}

func (s *Store) ClearPositions(ctx context.Context, repo, ref, owner string, now time.Time, tip, top string) (bool, error) {
	var stmts []Stmt
	for _, table := range []string{"commit_positions_stage", "commit_positions"} {
		stmts = append(stmts, Q(`DELETE FROM `+table+` WHERE repo = ?1 AND ref = ?2 AND `+sqlcore.LeaseHeld+` AND `+sqlcore.NotDeleted("?1")+` AND `+sqlcore.ClearGuard, repo, ref, owner, now.UnixMicro(), tip, top))
	}
	if _, err := s.write(ctx, "clear positions", stmts...); err != nil {
		return false, err
	}
	if err := s.lostOr(ctx, repo, func() error { return sqlcore.LandLeaseLost(ctx, s.probe(), repo, ref, owner, now) }); err != nil {
		return false, err
	}
	t, err := s.PositionTop(ctx, repo, ref)
	return t.N == 0, err
}

func (s *Store) PruneStagedPositions(ctx context.Context, before time.Time) error {
	_, err := s.write(ctx, "prune staged positions", Q(`DELETE FROM commit_positions_stage WHERE staged_at < ?`, before.UnixMicro()))
	return err
}

// ProtectedRepos lists in pages by repo.
func (s *Store) ProtectedRepos(ctx context.Context) ([]string, error) {
	var out []string
	after, n := "", s.page(2000)
	for {
		rows, err := s.read(ctx, "list protected repos", `SELECT repo FROM protected_refs WHERE patterns <> '[]' AND repo > ? ORDER BY repo LIMIT ?`, after, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			if err := row.Scan(&after); err != nil {
				return nil, err
			}
			out = append(out, after)
		}
		if len(rows) < n {
			return out, nil
		}
	}
}
