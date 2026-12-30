package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

const tombstoneColumns = `repo, deleted_at, finished_at, cursor`

func scanDeletion(row rowScanner) (meta.RepoDeletion, error) {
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

func (s *Store) DeleteRepo(ctx context.Context, path, repoText string, now time.Time) (meta.RepoDeletion, error) {
	var d meta.RepoDeletion
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO repo_deletions (repo, deleted_at) SELECT ?1, ?3 WHERE EXISTS (SELECT 1 FROM repos WHERE path = ?2)
			ON CONFLICT (repo) DO NOTHING`, repoText, path, now.UnixMicro()); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM repos WHERE path = ?`, path); err != nil {
			return err
		}
		var err error
		d, err = scanDeletion(tx.QueryRowContext(ctx, `SELECT `+tombstoneColumns+` FROM repo_deletions WHERE repo = ?`, repoText))
		return err
	})
	if errors.Is(err, sql.ErrNoRows) {
		return meta.RepoDeletion{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.RepoDeletion{}, fmt.Errorf("sqlite: delete repo: %w", err)
	}
	return d, nil
}

func (s *Store) RepoDeletions(ctx context.Context) ([]meta.RepoDeletion, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+tombstoneColumns+` FROM repo_deletions WHERE finished_at IS NULL ORDER BY deleted_at, repo`)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list repo deletions: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []meta.RepoDeletion
	for rows.Next() {
		d, err := scanDeletion(rows)
		if err != nil {
			return nil, fmt.Errorf("sqlite: list repo deletions: %w", err)
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list repo deletions: %w", err)
	}
	return out, nil
}

func (s *Store) AdvanceRepoDelete(ctx context.Context, repo, cursor string) error {
	res, err := s.db.ExecContext(ctx, `UPDATE repo_deletions SET cursor = ? WHERE repo = ? AND finished_at IS NULL`, cursor, repo)
	if err != nil {
		return fmt.Errorf("sqlite: advance repo delete: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return meta.ErrNotFound
	}
	return nil
}

func (s *Store) FinishRepoDelete(ctx context.Context, repo string, now time.Time) error {
	res, err := s.db.ExecContext(ctx, `UPDATE repo_deletions SET finished_at = COALESCE(finished_at, ?) WHERE repo = ?`, now.UnixMicro(), repo)
	if err != nil {
		return fmt.Errorf("sqlite: finish repo delete: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return meta.ErrNotFound
	}
	return nil
}

func (s *Store) RepoWorkspaces(ctx context.Context, repo, after string, limit int) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM workspaces WHERE repo = ? AND id > ? ORDER BY id LIMIT ?`, repo, after, limit)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list repo workspaces: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("sqlite: list repo workspaces: %w", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list repo workspaces: %w", err)
	}
	return out, nil
}

// purgePages deletes at most ?2 rows of a table of repo ?1, picked by the key order of the table.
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
	`DELETE FROM pack_manifests WHERE repo = ?1`,
	`DELETE FROM search_manifests WHERE (repo, ref) IN (SELECT repo, ref FROM search_manifests WHERE repo = ?1 ORDER BY ref LIMIT ?2)`,
	`DELETE FROM layer_chunk_lists WHERE (repo, key, place) IN (SELECT repo, key, place FROM layer_chunk_lists WHERE repo = ?1 ORDER BY key, place LIMIT ?2)`,
	`DELETE FROM layers WHERE (repo, key) IN (SELECT a.repo, a.key FROM layers a WHERE a.repo = ?1 AND NOT EXISTS (SELECT 1 FROM layer_chunk_lists l WHERE l.repo = a.repo AND l.key = a.key) ORDER BY a.key LIMIT ?2)`,
	`DELETE FROM layer_chunks WHERE (repo, name) IN (SELECT c.repo, c.name FROM layer_chunks c WHERE c.repo = ?1 AND NOT EXISTS (SELECT 1 FROM layer_chunk_lists l WHERE l.repo = c.repo AND l.name = c.name) ORDER BY c.name LIMIT ?2)`,
	`DELETE FROM pack_retired WHERE (repo, key) IN (SELECT repo, key FROM pack_retired WHERE repo = ?1 ORDER BY key LIMIT ?2)`,
	`DELETE FROM small_locators WHERE (scope, kind, object_id, workspace_id, generation) IN (
		SELECT l.scope, l.kind, l.object_id, l.workspace_id, l.generation FROM small_locators l JOIN small_bodies b ON b.workspace_id = l.workspace_id AND b.generation = l.generation WHERE b.repo = ?1 ORDER BY l.workspace_id, l.generation, l.scope, l.kind, l.object_id LIMIT ?2)`,
	`DELETE FROM small_bodies WHERE (workspace_id, generation) IN (SELECT b.workspace_id, b.generation FROM small_bodies b WHERE b.repo = ?1 AND NOT EXISTS (SELECT 1 FROM small_locators l WHERE l.workspace_id = b.workspace_id AND l.generation = b.generation) ORDER BY b.workspace_id, b.generation LIMIT ?2)`,
	`DELETE FROM write_decisions WHERE (workspace_id, id) IN (SELECT d.workspace_id, d.id FROM write_decisions d JOIN workspaces w ON w.id = d.workspace_id WHERE w.repo = ?1 ORDER BY d.workspace_id, d.id LIMIT ?2)`,
	`DELETE FROM small_usage WHERE scope = 'r:' || ?1 AND NOT EXISTS (SELECT 1 FROM small_bodies WHERE repo = ?1) AND ?2 > 0`,
	`DELETE FROM small_usage WHERE scope IN (SELECT u.scope FROM small_usage u JOIN workspaces w ON u.scope = 'w:' || w.id WHERE w.repo = ?1 AND NOT EXISTS (SELECT 1 FROM small_bodies b WHERE b.workspace_id = w.id) ORDER BY u.scope LIMIT ?2)`,
	`DELETE FROM op_heads WHERE workspace_id IN (SELECT w.id FROM workspaces w JOIN op_heads h ON h.workspace_id = w.id WHERE w.repo = ?1 ORDER BY w.id LIMIT ?2)`,
	`UPDATE workspaces SET owner = '', op = '', snapshot = '' WHERE id IN (SELECT id FROM workspaces WHERE repo = ?1 AND (owner <> '' OR op <> '' OR snapshot <> '') ORDER BY id LIMIT ?2)`,
}

const (
	cursorsOfPage = `SELECT count(*) FROM subscription_cursors WHERE sub_id IN (SELECT id FROM subscriptions WHERE repo = ?1 ORDER BY id LIMIT ?2)`
	deletePage    = `DELETE FROM subscriptions WHERE id IN (SELECT id FROM subscriptions WHERE repo = ?1 ORDER BY id LIMIT ?2)`
	tokenPage     = `SELECT id FROM user_tokens WHERE id > ?1 ORDER BY id LIMIT ?2`
	dropFromToken = `
		UPDATE user_tokens SET
			repos = (SELECT json_group_array(value) FROM json_each(user_tokens.repos) WHERE value <> ?1),
			revoked_at = CASE WHEN NOT EXISTS (SELECT 1 FROM json_each(user_tokens.repos) WHERE value <> ?1) THEN COALESCE(revoked_at, ?4) ELSE revoked_at END
		WHERE id IN (SELECT id FROM user_tokens WHERE id > ?2 ORDER BY id LIMIT ?3)
			AND EXISTS (SELECT 1 FROM json_each(user_tokens.repos) WHERE value = ?1)`
)

func (s *Store) PurgeRepo(ctx context.Context, repo string, limit int, after string) (meta.PurgeResult, error) {
	var res meta.PurgeResult
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		var found bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = ?)`, repo).Scan(&found); err != nil {
			return err
		}
		if !found {
			return meta.ErrNotFound
		}
		var cursors int
		if err := tx.QueryRowContext(ctx, cursorsOfPage, repo, limit).Scan(&cursors); err != nil {
			return err
		}
		res.Changed = cursors
		for _, stmt := range append(purgePages, deletePage, dropFromToken) {
			args := []any{repo, limit}
			if stmt == dropFromToken {
				args = []any{repo, after, limit, micros()}
			}
			r, err := tx.ExecContext(ctx, stmt, args...)
			if err != nil {
				return err
			}
			n, err := r.RowsAffected()
			if err != nil {
				return err
			}
			res.Changed += int(n)
		}
		return scanTokenEnd(ctx, tx, after, limit, &res)
	})
	if errors.Is(err, meta.ErrNotFound) {
		return meta.PurgeResult{}, err
	}
	if err != nil {
		return meta.PurgeResult{}, fmt.Errorf("sqlite: purge repo: %w", err)
	}
	return res, nil
}

// scanTokenEnd sets the continuation: the last token id of the page, or none when the page is short.
func scanTokenEnd(ctx context.Context, tx *sql.Tx, after string, limit int, res *meta.PurgeResult) error {
	rows, err := tx.QueryContext(ctx, tokenPage, after, limit)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	n, last := 0, ""
	for rows.Next() {
		n++
		if err := rows.Scan(&last); err != nil {
			return err
		}
	}
	if n == limit {
		res.Tokens = last
	}
	return rows.Err()
}

// repoDeleted returns ErrRepoDeleted when a tombstone has the repo text.
func (s *Store) repoDeleted(ctx context.Context, repo string) error {
	var found bool
	if err := s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = ?)`, repo).Scan(&found); err != nil {
		return fmt.Errorf("sqlite: read tombstone: %w", err)
	}
	if found {
		return meta.ErrRepoDeleted
	}
	return nil
}

// refsRefused is the error of a repository that OwnsRefs refuses: ErrRepoDeleted or HomeElsewhere, and nil for another.
// It is ErrRefFixed when a fixed pattern matches moves, the ref that the write moves or deletes, empty for none.
func (s *Store) refsRefused(ctx context.Context, repo, moves string) error {
	var deleted, fixed bool
	var home string
	if err := s.db.QueryRowContext(ctx, `SELECT NOT `+sqlcore.NotDeleted("?1")+`, COALESCE(`+sqlcore.HomeOf("?1")+`, ''), ?2 <> '' AND NOT `+sqlcore.NotFixed("?1", "?2"), repo, moves).Scan(&deleted, &home, &fixed); err != nil {
		return fmt.Errorf("sqlite: read home: %w", err)
	}
	switch {
	case deleted:
		return meta.ErrRepoDeleted
	case home != "":
		return &meta.HomeElsewhere{Home: home}
	case fixed:
		return meta.ErrRefFixed
	}
	return nil
}

// refsLostOr is lostOr for a write at the time now with the conditions OwnsRefs and NotHeld.
func (s *Store) refsLostOr(ctx context.Context, repo, moves string, now int64, lost func() error) error {
	if err := s.refsRefused(ctx, repo, moves); err != nil {
		return err
	}
	var held bool
	if err := s.db.QueryRowContext(ctx, sqlcore.Held, repo, now).Scan(&held); err != nil {
		return fmt.Errorf("sqlite: read move: %w", err)
	}
	if held {
		return meta.ErrMoving
	}
	return lost()
}

// lostOr picks ErrRepoDeleted before the error that lost computes.
func (s *Store) lostOr(ctx context.Context, repo string, lost func() error) error {
	if err := s.repoDeleted(ctx, repo); err != nil {
		return err
	}
	return lost()
}
