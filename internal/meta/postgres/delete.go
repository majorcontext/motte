package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"go.majorcontext.com/motte/meta"
)

const tombstoneColumns = `repo, deleted_at, finished_at, cursor`

func scanDeletion(row pgx.Row) (meta.RepoDeletion, error) {
	var d meta.RepoDeletion
	var finished *time.Time
	if err := row.Scan(&d.Repo, &d.DeletedAt, &finished, &d.Cursor); err != nil {
		return meta.RepoDeletion{}, err
	}
	d.DeletedAt = d.DeletedAt.UTC()
	if finished != nil {
		d.FinishedAt = finished.UTC()
	}
	return d, nil
}

func (s *Store) DeleteRepo(ctx context.Context, path, repoText string, now time.Time) (meta.RepoDeletion, error) {
	var d meta.RepoDeletion
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return d, fmt.Errorf("postgres: delete repo: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if err := lockRepoIdentity(ctx, tx, path, false); err != nil {
		return d, fmt.Errorf("postgres: delete repo: %w", err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO repo_deletions (repo, deleted_at) SELECT $1::text, $3::timestamptz WHERE EXISTS (SELECT 1 FROM repos WHERE path = $2)
		ON CONFLICT (repo) DO NOTHING`, repoText, path, now)
	if err == nil {
		_, err = tx.Exec(ctx, `DELETE FROM repos WHERE path = $1`, path)
	}
	if err != nil {
		return d, fmt.Errorf("postgres: delete repo: %w", err)
	}
	d, err = scanDeletion(tx.QueryRow(ctx, `SELECT `+tombstoneColumns+` FROM repo_deletions WHERE repo = $1`, repoText))
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.RepoDeletion{}, meta.ErrNotFound
	}
	if err == nil {
		err = tx.Commit(ctx)
	}
	if err != nil {
		return meta.RepoDeletion{}, fmt.Errorf("postgres: delete repo: %w", err)
	}
	return d, nil
}

func (s *Store) RepoDeletions(ctx context.Context) ([]meta.RepoDeletion, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+tombstoneColumns+` FROM repo_deletions WHERE finished_at IS NULL ORDER BY deleted_at, repo COLLATE "C"`)
	if err != nil {
		return nil, fmt.Errorf("postgres: list repo deletions: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (meta.RepoDeletion, error) { return scanDeletion(r) })
	if err != nil {
		return nil, fmt.Errorf("postgres: list repo deletions: %w", err)
	}
	return out, nil
}

func (s *Store) AdvanceRepoDelete(ctx context.Context, repo, cursor string) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE repo_deletions SET cursor = $2 WHERE repo = $1 AND finished_at IS NULL`, repo, cursor)
	if err != nil {
		return fmt.Errorf("postgres: advance repo delete: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return meta.ErrNotFound
	}
	return nil
}

func (s *Store) FinishRepoDelete(ctx context.Context, repo string, now time.Time) error {
	tag, err := s.Pool.Exec(ctx, `UPDATE repo_deletions SET finished_at = COALESCE(finished_at, $2) WHERE repo = $1`, repo, now)
	if err != nil {
		return fmt.Errorf("postgres: finish repo delete: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return meta.ErrNotFound
	}
	return nil
}

func (s *Store) RepoWorkspaces(ctx context.Context, repo, after string, limit int) ([]string, error) {
	rows, err := s.Pool.Query(ctx, `SELECT id FROM workspaces WHERE repo COLLATE "C" = $1 AND id COLLATE "C" > $2 ORDER BY id COLLATE "C" LIMIT $3`, repo, after, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres: list repo workspaces: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("postgres: list repo workspaces: %w", err)
	}
	return out, nil
}

// purgePages deletes at most $2 rows of a table of repo $1, picked by the key order of the table.
var purgePages = []string{
	`DELETE FROM commit_positions WHERE (repo, ref, n) IN (SELECT repo, ref, n FROM commit_positions WHERE repo = $1 ORDER BY ref, n LIMIT $2)`,
	`DELETE FROM commit_positions_stage WHERE (repo, ref, stage, i) IN (SELECT repo, ref, stage, i FROM commit_positions_stage WHERE repo = $1 ORDER BY ref, stage, i LIMIT $2)`,
	`DELETE FROM position_branches WHERE (repo, ref) IN (SELECT repo, ref FROM position_branches WHERE repo = $1 ORDER BY ref LIMIT $2)`,
	`DELETE FROM refs WHERE (repo, name) IN (SELECT repo, name FROM refs WHERE repo = $1 ORDER BY name LIMIT $2)`,
	`DELETE FROM events WHERE (partition, seq) IN (SELECT partition, seq FROM events WHERE repo = $1 ORDER BY partition, seq LIMIT $2)`,
	`DELETE FROM protected_refs WHERE repo = $1 AND $2::bigint > 0`,
	`DELETE FROM history_marks WHERE repo = $1 AND $2::bigint > 0`,
	`DELETE FROM repo_moves WHERE repo = $1 AND $2::bigint > 0`,
	`DELETE FROM repo_move_refs WHERE (repo, name) IN (SELECT repo, name FROM repo_move_refs WHERE repo = $1 ORDER BY name LIMIT $2)`,
	`DELETE FROM proven_commits WHERE (repo, commit_sha) IN (SELECT repo, commit_sha FROM proven_commits WHERE repo = $1 ORDER BY commit_sha LIMIT $2)`,
	`DELETE FROM home_refs WHERE (repo, name) IN (SELECT repo, name FROM home_refs WHERE repo = $1 ORDER BY name LIMIT $2)`,
	`DELETE FROM home_tips WHERE (repo, name) IN (SELECT repo, name FROM home_tips WHERE repo = $1 ORDER BY name LIMIT $2)`,
	`DELETE FROM home_marks WHERE repo = $1 AND $2::bigint > 0`,
	`DELETE FROM replaced_refs WHERE (repo, kind, name) IN (SELECT repo, kind, name FROM replaced_refs WHERE repo = $1 ORDER BY kind, name LIMIT $2)`,
	`DELETE FROM land_queue WHERE (repo, id) IN (SELECT repo, id FROM land_queue WHERE repo = $1 ORDER BY id LIMIT $2)`,
	`DELETE FROM land_leases WHERE (repo, ref) IN (SELECT repo, ref FROM land_leases WHERE repo = $1 ORDER BY ref LIMIT $2)`,
	`DELETE FROM land_heads WHERE (repo, ref) IN (SELECT repo, ref FROM land_heads WHERE repo = $1 ORDER BY ref LIMIT $2)`,
	`DELETE FROM land_log WHERE (repo, ref, n) IN (SELECT repo, ref, n FROM land_log WHERE repo = $1 ORDER BY ref, n LIMIT $2)`,
	`DELETE FROM pack_manifests WHERE repo = $1 AND $2::bigint > 0`,
	`DELETE FROM search_manifests WHERE (repo, ref) IN (SELECT repo, ref FROM search_manifests WHERE repo = $1 ORDER BY ref COLLATE "C" LIMIT $2)`,
	`DELETE FROM layer_chunk_lists WHERE (repo, key, place) IN (SELECT repo, key, place FROM layer_chunk_lists WHERE repo = $1 ORDER BY key, place LIMIT $2)`,
	`DELETE FROM layers WHERE (repo, key) IN (SELECT a.repo, a.key FROM layers a WHERE a.repo = $1 AND NOT EXISTS (SELECT 1 FROM layer_chunk_lists l WHERE l.repo = a.repo AND l.key = a.key) ORDER BY a.key LIMIT $2)`,
	`DELETE FROM layer_chunks WHERE (repo, name) IN (SELECT c.repo, c.name FROM layer_chunks c WHERE c.repo = $1 AND NOT EXISTS (SELECT 1 FROM layer_chunk_lists l WHERE l.repo = c.repo AND l.name = c.name) ORDER BY c.name LIMIT $2)`,
	`DELETE FROM pack_retired WHERE (repo, key) IN (SELECT repo, key FROM pack_retired WHERE repo = $1 ORDER BY key LIMIT $2)`,
	`DELETE FROM small_locators WHERE (scope, kind, object_id, workspace_id, generation) IN (
		SELECT l.scope, l.kind, l.object_id, l.workspace_id, l.generation FROM small_locators l JOIN small_bodies b ON b.workspace_id = l.workspace_id AND b.generation = l.generation WHERE b.repo = $1 ORDER BY l.workspace_id COLLATE "C", l.generation, l.scope COLLATE "C", l.kind COLLATE "C", l.object_id COLLATE "C" LIMIT $2)`,
	`DELETE FROM small_bodies WHERE (workspace_id, generation) IN (SELECT b.workspace_id, b.generation FROM small_bodies b WHERE b.repo = $1 AND NOT EXISTS (SELECT 1 FROM small_locators l WHERE l.workspace_id = b.workspace_id AND l.generation = b.generation) ORDER BY b.workspace_id COLLATE "C", b.generation LIMIT $2)`,
	`DELETE FROM write_decisions WHERE (workspace_id, id) IN (SELECT d.workspace_id, d.id FROM write_decisions d JOIN workspaces w ON w.id = d.workspace_id WHERE w.repo COLLATE "C" = $1 ORDER BY d.workspace_id COLLATE "C", d.id COLLATE "C" LIMIT $2)`,
	`DELETE FROM small_usage WHERE scope = 'r:' || $1 AND NOT EXISTS (SELECT 1 FROM small_bodies WHERE repo = $1) AND $2::bigint > 0`,
	`DELETE FROM small_usage WHERE scope IN (SELECT u.scope FROM small_usage u JOIN workspaces w ON u.scope = 'w:' || w.id WHERE w.repo COLLATE "C" = $1 AND NOT EXISTS (SELECT 1 FROM small_bodies b WHERE b.workspace_id = w.id) ORDER BY u.scope COLLATE "C" LIMIT $2)`,
	`DELETE FROM op_heads WHERE workspace_id IN (SELECT w.id FROM workspaces w JOIN op_heads h ON h.workspace_id = w.id WHERE w.repo COLLATE "C" = $1 ORDER BY w.id COLLATE "C" LIMIT $2)`,
	`UPDATE workspaces SET owner = '', op = '', snapshot = '' WHERE id IN (
		SELECT id FROM workspaces WHERE repo COLLATE "C" = $1 AND (owner <> '' OR op <> '' OR snapshot <> '') ORDER BY id COLLATE "C" LIMIT $2)`,
}

// purgeSubscriptions counts the cursors that the cascade removes with the page of subscriptions.
const purgeSubscriptions = `
	WITH page AS (SELECT id FROM subscriptions WHERE repo = $1 ORDER BY id LIMIT $2),
	cur AS (SELECT count(*) AS n FROM subscription_cursors WHERE sub_id IN (SELECT id FROM page)),
	gone AS (DELETE FROM subscriptions WHERE id IN (SELECT id FROM page) RETURNING 1)
	SELECT (SELECT n FROM cur) + (SELECT count(*) FROM gone)`

// purgeTokens drops the repo from the page of tokens after $3, and revokes a token that it empties. It returns the
// number of changed tokens, the last id of the page and the size of the page.
const purgeTokens = `
	WITH page AS (SELECT id FROM user_tokens WHERE id COLLATE "C" > $3 ORDER BY id COLLATE "C" LIMIT $2),
	changed AS (
		UPDATE user_tokens u SET repos = array_remove(u.repos, $1),
			revoked_at = CASE WHEN cardinality(array_remove(u.repos, $1)) = 0 THEN COALESCE(u.revoked_at, now()) ELSE u.revoked_at END
		WHERE u.id IN (SELECT id FROM page) AND $1 = ANY (u.repos) RETURNING 1)
	SELECT (SELECT count(*) FROM changed), COALESCE((SELECT max(id COLLATE "C") FROM page), ''), (SELECT count(*) FROM page)`

func (s *Store) PurgeRepo(ctx context.Context, repo string, limit int, after string) (meta.PurgeResult, error) {
	var res meta.PurgeResult
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return res, fmt.Errorf("postgres: purge repo: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	var found bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = $1)`, repo).Scan(&found); err != nil {
		return res, fmt.Errorf("postgres: purge repo: %w", err)
	}
	if !found {
		return res, meta.ErrNotFound
	}
	for _, stmt := range purgePages {
		tag, err := tx.Exec(ctx, stmt, repo, limit)
		if err != nil {
			return meta.PurgeResult{}, fmt.Errorf("postgres: purge repo: %w", err)
		}
		res.Changed += int(tag.RowsAffected())
	}
	var subs, tokens, size int
	var last string
	if err := tx.QueryRow(ctx, purgeSubscriptions, repo, limit).Scan(&subs); err != nil {
		return meta.PurgeResult{}, fmt.Errorf("postgres: purge repo: %w", err)
	}
	if err := tx.QueryRow(ctx, purgeTokens, repo, limit, after).Scan(&tokens, &last, &size); err != nil {
		return meta.PurgeResult{}, fmt.Errorf("postgres: purge repo: %w", err)
	}
	res.Changed += subs + tokens
	if size == limit {
		res.Tokens = last
	}
	if err := tx.Commit(ctx); err != nil {
		return meta.PurgeResult{}, fmt.Errorf("postgres: purge repo: %w", err)
	}
	return res, nil
}
