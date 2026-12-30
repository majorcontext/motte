package d1

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"go.majorcontext.com/motte/meta"
)

const tombstoneColumns = `repo, deleted_at, finished_at, cursor`

func scanDeletion(row Row) (meta.RepoDeletion, error) {
	var d meta.RepoDeletion
	var deleted int64
	var finished sql.NullInt64
	if err := row.Scan(&d.Repo, &deleted, &finished, &d.Cursor); err != nil {
		return meta.RepoDeletion{}, err
	}
	d.DeletedAt = time.UnixMicro(deleted).UTC()
	if finished.Valid {
		d.FinishedAt = time.UnixMicro(finished.Int64).UTC()
	}
	return d, nil
}

// DeleteRepo is a batch of two statements. A tombstone is never removed, so the read after the batch sees it.
func (s *Store) DeleteRepo(ctx context.Context, path, repoText string, now time.Time) (meta.RepoDeletion, error) {
	if _, err := s.write(ctx, "delete repo",
		Q(`INSERT INTO repo_deletions (repo, deleted_at) SELECT ?1, ?3 WHERE EXISTS (SELECT 1 FROM repos WHERE path = ?2) ON CONFLICT (repo) DO NOTHING`, repoText, path, now.UnixMicro()),
		Q(`DELETE FROM repos WHERE path = ?`, path)); err != nil {
		return meta.RepoDeletion{}, err
	}
	rows, err := s.read(ctx, "read tombstone", `SELECT `+tombstoneColumns+` FROM repo_deletions WHERE repo = ?`, repoText)
	if err != nil {
		return meta.RepoDeletion{}, err
	}
	if len(rows) == 0 {
		return meta.RepoDeletion{}, meta.ErrNotFound
	}
	d, err := scanDeletion(rows[0])
	if err != nil {
		return meta.RepoDeletion{}, fmt.Errorf("d1: delete repo: %w", err)
	}
	return d, nil
}

// RepoDeletions lists in pages by repo text and sorts the result.
func (s *Store) RepoDeletions(ctx context.Context) ([]meta.RepoDeletion, error) {
	var out []meta.RepoDeletion
	after, n := "", s.page(500)
	for {
		rows, err := s.read(ctx, "list repo deletions", `SELECT `+tombstoneColumns+` FROM repo_deletions WHERE finished_at IS NULL AND repo > ? ORDER BY repo LIMIT ?`, after, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			d, err := scanDeletion(row)
			if err != nil {
				return nil, fmt.Errorf("d1: list repo deletions: %w", err)
			}
			after = d.Repo
			out = append(out, d)
		}
		if len(rows) < n {
			break
		}
	}
	slices.SortStableFunc(out, func(a, b meta.RepoDeletion) int {
		if c := a.DeletedAt.Compare(b.DeletedAt); c != 0 {
			return c
		}
		return strings.Compare(a.Repo, b.Repo)
	})
	return out, nil
}

func (s *Store) AdvanceRepoDelete(ctx context.Context, repo, cursor string) error {
	res, err := s.write(ctx, "advance repo delete", Q(`UPDATE repo_deletions SET cursor = ? WHERE repo = ? AND finished_at IS NULL`, cursor, repo))
	if err != nil {
		return err
	}
	if res[0].Changes == 0 {
		return meta.ErrNotFound
	}
	return nil
}

func (s *Store) FinishRepoDelete(ctx context.Context, repo string, now time.Time) error {
	res, err := s.write(ctx, "finish repo delete", Q(`UPDATE repo_deletions SET finished_at = COALESCE(finished_at, ?) WHERE repo = ?`, now.UnixMicro(), repo))
	if err != nil {
		return err
	}
	if res[0].Changes == 0 {
		return meta.ErrNotFound
	}
	return nil
}

// RepoWorkspaces reads in pages of at most the listing page size.
func (s *Store) RepoWorkspaces(ctx context.Context, repo, after string, limit int) ([]string, error) {
	var out []string
	for len(out) < limit {
		n := min(limit-len(out), s.page(2000))
		rows, err := s.read(ctx, "list repo workspaces", `SELECT id FROM workspaces WHERE repo = ? AND id > ? ORDER BY id LIMIT ?`, repo, after, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			if err := row.Scan(&after); err != nil {
				return nil, fmt.Errorf("d1: list repo workspaces: %w", err)
			}
			out = append(out, after)
		}
		if len(rows) < n {
			break
		}
	}
	return out, nil
}

// purgePages deletes at most ?2 rows of a table of repo ?1, picked by the key order of the table. A table that holds
// one row for each repo has no limit.
var purgePages = []string{
	`DELETE FROM commit_positions WHERE (repo, ref, n) IN (SELECT repo, ref, n FROM commit_positions WHERE repo = ?1 ORDER BY ref, n LIMIT ?2)`,
	`DELETE FROM commit_positions_stage WHERE (repo, ref, stage, i) IN (SELECT repo, ref, stage, i FROM commit_positions_stage WHERE repo = ?1 ORDER BY ref, stage, i LIMIT ?2)`,
	`DELETE FROM position_branches WHERE (repo, ref) IN (SELECT repo, ref FROM position_branches WHERE repo = ?1 ORDER BY ref LIMIT ?2)`,
	`DELETE FROM refs WHERE (repo, name) IN (SELECT repo, name FROM refs WHERE repo = ?1 ORDER BY name LIMIT ?2)`,
	`DELETE FROM events WHERE (partition, seq) IN (SELECT partition, seq FROM events WHERE repo = ?1 ORDER BY partition, seq LIMIT ?2)`,
	`DELETE FROM protected_refs WHERE repo = ?1`,
	`DELETE FROM history_marks WHERE repo = ?1`,
	`DELETE FROM repo_moves WHERE repo = ?1`,
	`DELETE FROM repo_move_refs WHERE (repo, name) IN (SELECT repo, name FROM repo_move_refs WHERE repo = ?1 ORDER BY name LIMIT ?2)`,
	`DELETE FROM proven_commits WHERE (repo, commit_sha) IN (SELECT repo, commit_sha FROM proven_commits WHERE repo = ?1 ORDER BY commit_sha LIMIT ?2)`,
	`DELETE FROM home_refs WHERE (repo, name) IN (SELECT repo, name FROM home_refs WHERE repo = ?1 ORDER BY name LIMIT ?2)`,
	`DELETE FROM home_tips WHERE (repo, name) IN (SELECT repo, name FROM home_tips WHERE repo = ?1 ORDER BY name LIMIT ?2)`,
	`DELETE FROM home_marks WHERE repo = ?1`,
	`DELETE FROM replaced_refs WHERE (repo, kind, name) IN (SELECT repo, kind, name FROM replaced_refs WHERE repo = ?1 ORDER BY kind, name LIMIT ?2)`,
	`DELETE FROM land_queue WHERE seq IN (SELECT seq FROM land_queue WHERE repo = ?1 ORDER BY id LIMIT ?2)`,
	`DELETE FROM land_leases WHERE (repo, ref) IN (SELECT repo, ref FROM land_leases WHERE repo = ?1 ORDER BY ref LIMIT ?2)`,
	`DELETE FROM land_heads WHERE (repo, ref) IN (SELECT repo, ref FROM land_heads WHERE repo = ?1 ORDER BY ref LIMIT ?2)`,
	`DELETE FROM land_log WHERE (repo, ref, n) IN (SELECT repo, ref, n FROM land_log WHERE repo = ?1 ORDER BY ref, n LIMIT ?2)`,
	`DELETE FROM pack_manifest_chunks WHERE (repo, stage, n) IN (SELECT repo, stage, n FROM pack_manifest_chunks WHERE repo = ?1 ORDER BY stage, n LIMIT ?2)`,
	`DELETE FROM pack_manifest_heads WHERE repo = ?1`,
	`DELETE FROM pack_manifests WHERE repo = ?1`,
	`DELETE FROM search_manifests WHERE (repo, ref) IN (SELECT repo, ref FROM search_manifests WHERE repo = ?1 ORDER BY ref LIMIT ?2)`,
	`DELETE FROM layer_chunk_lists WHERE (repo, key, place) IN (SELECT repo, key, place FROM layer_chunk_lists WHERE repo = ?1 ORDER BY key, place LIMIT ?2)`,
	`DELETE FROM layers WHERE (repo, key) IN (SELECT a.repo, a.key FROM layers a WHERE a.repo = ?1 AND NOT EXISTS (SELECT 1 FROM layer_chunk_lists l WHERE l.repo = a.repo AND l.key = a.key) ORDER BY a.key LIMIT ?2)`,
	`DELETE FROM layer_chunks WHERE (repo, name) IN (SELECT c.repo, c.name FROM layer_chunks c WHERE c.repo = ?1 AND NOT EXISTS (SELECT 1 FROM layer_chunk_lists l WHERE l.repo = c.repo AND l.name = c.name) ORDER BY c.name LIMIT ?2)`,
	`DELETE FROM pack_retired WHERE (repo, key) IN (SELECT repo, key FROM pack_retired WHERE repo = ?1 ORDER BY key LIMIT ?2)`,
	`DELETE FROM op_heads WHERE workspace_id IN (SELECT w.id FROM workspaces w JOIN op_heads h ON h.workspace_id = w.id WHERE w.repo = ?1 ORDER BY w.id LIMIT ?2)`,
	`UPDATE workspaces SET owner = '', op = '', snapshot = '' WHERE id IN (SELECT id FROM workspaces WHERE repo = ?1 AND (owner <> '' OR op <> '' OR snapshot <> '') ORDER BY id LIMIT ?2)`,
	`DELETE FROM subscriptions WHERE id IN (SELECT id FROM subscriptions WHERE repo = ?1 ORDER BY id LIMIT ?2)`,
	`
		UPDATE user_tokens SET
			repos = (SELECT json_group_array(value) FROM json_each(user_tokens.repos) WHERE value <> ?1),
			revoked_at = CASE WHEN NOT EXISTS (SELECT 1 FROM json_each(user_tokens.repos) WHERE value <> ?1) THEN COALESCE(revoked_at, ?4) ELSE revoked_at END
		WHERE id IN (SELECT id FROM user_tokens WHERE id > ?3 ORDER BY id LIMIT ?2)
			AND EXISTS (SELECT 1 FROM json_each(user_tokens.repos) WHERE value = ?1)`,
}

const (
	cursorsOfPage = `SELECT count(*) FROM subscription_cursors WHERE sub_id IN (SELECT id FROM subscriptions WHERE repo = ?1 ORDER BY id LIMIT ?2)`
	tokenEnd      = `SELECT count(*), max(id) FROM (SELECT id FROM user_tokens WHERE id > ?3 ORDER BY id LIMIT ?2)`
)

// PurgeRepo is one batch of a fixed number of statements, each bound to limit rows. The cursor count runs first,
// because the subscription delete cascades. A tombstone is never removed, so the read before the batch holds.
func (s *Store) PurgeRepo(ctx context.Context, repo string, limit int, after string) (meta.PurgeResult, error) {
	found, err := s.read(ctx, "read tombstone", `SELECT 1 FROM repo_deletions WHERE repo = ?`, repo)
	if err != nil {
		return meta.PurgeResult{}, err
	}
	if len(found) == 0 {
		return meta.PurgeResult{}, meta.ErrNotFound
	}
	args := []any{repo, limit, after, micros()}
	stmts := []Stmt{Q(cursorsOfPage, args...)}
	for _, text := range purgePages {
		stmts = append(stmts, Q(text, args...))
	}
	stmts = append(stmts, Q(tokenEnd, args...))
	res, err := s.write(ctx, "purge repo", stmts...)
	if err != nil {
		return meta.PurgeResult{}, err
	}
	var out meta.PurgeResult
	var cursors int
	if err := scanFirst(res[0].Rows, "purge repo", []any{&cursors}); err != nil {
		return meta.PurgeResult{}, err
	}
	out.Changed = cursors
	for _, r := range res[1 : len(res)-1] {
		out.Changed += int(r.Changes)
	}
	var n int
	var last sql.NullString
	if err := scanFirst(res[len(res)-1].Rows, "purge repo", []any{&n, &last}); err != nil && !errors.Is(err, sql.ErrNoRows) {
		return meta.PurgeResult{}, err
	}
	if n == limit && last.Valid {
		out.Tokens = last.String
	}
	return out, nil
}
