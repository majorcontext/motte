// Package postgres is the PostgreSQL backend of meta.Store.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

// Store keeps the metadata in the schema of Pool.
type Store struct {
	Pool           *pgxpool.Pool
	fenceHook      func()
	afterReadHook  func()
	afterFenceHook func()
	retireHook     func()
	at             meta.Place
}

var _ meta.Store = (*Store)(nil)

// Open connects to the database at dsn and applies the migrations. log names a migration that waits for a lock.
func Open(ctx context.Context, dsn string, log *slog.Logger) (*Store, error) {
	first, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres: open: %w", err)
	}
	err = Migrate(ctx, first, log)
	first.Close()
	if err != nil {
		return nil, err
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("postgres: open: %w", err)
	}
	cfg.AfterConnect = PrepareConn
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("postgres: open: %w", err)
	}
	return &Store{Pool: pool}, nil
}

func (s *Store) Close() { s.Pool.Close() }

// Ping checks that the database answers.
func (s *Store) Ping(ctx context.Context) error { return s.Pool.Ping(ctx) }

func uniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

func (s *Store) CreateRepo(ctx context.Context, r meta.Repo, repoText, commit string) error {
	if r.Home != "" {
		return s.createHomed(ctx, r, repoText)
	}
	fence := func(tx pgx.Tx) error {
		if err := lockRepoIdentity(ctx, tx, r.Path, false); err != nil {
			return err
		}
		return s.fence(ctx, tx, repoText)
	}
	wrote, err := s.withEventBy(ctx, fence, meta.Partition(repoText, "main"), func(tx pgx.Tx, seq int64) (bool, error) {
		tag, err := tx.Exec(ctx, `
			WITH created AS (
				INSERT INTO repos (path, name, owner) VALUES ($1, $2, $3) ON CONFLICT (path) DO NOTHING RETURNING path),
			made AS (
				INSERT INTO refs (repo, name, commit_sha, generation)
				SELECT $4::text, 'main', $5::text, nextval('ref_generation') FROM created RETURNING generation)
			INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind)
			SELECT $8::int, $6::bigint, $4::text, 'main', '', $5::text, made.generation, $7::text FROM made`,
			r.Path, r.Name, r.Owner, repoText, commit, seq, meta.WriterOperator, meta.Partition(repoText, "main"))
		return tag.RowsAffected() == 1, err
	})
	if uniqueViolation(err) || err == nil && !wrote {
		return meta.ErrExists
	}
	if err != nil {
		return opErr("create repo", err)
	}
	return nil
}

// createHomed writes only the row: the refs and their events are at the home.
func (s *Store) createHomed(ctx context.Context, r meta.Repo, repoText string) error {
	var tag pgconn.CommandTag
	lock := func(ctx context.Context, tx pgx.Tx, repoText string) error {
		if err := lockRepoIdentity(ctx, tx, r.Path, false); err != nil {
			return err
		}
		return s.fence(ctx, tx, repoText)
	}
	err := s.fencedBy(ctx, lock, func(tx pgx.Tx) (err error) {
		tag, err = tx.Exec(ctx, `INSERT INTO repos (path, name, owner, home, home_guards) VALUES ($1, $2, $3, $4, $5) ON CONFLICT (path) DO NOTHING`, r.Path, r.Name, r.Owner, r.Home, sqlcore.EncodeGuards(r.Guards))
		return err
	}, repoText)
	if err == nil && tag.RowsAffected() == 0 {
		return meta.ErrExists
	}
	return opErr("create repo", err)
}

func (s *Store) Repo(ctx context.Context, path string) (meta.Repo, error) {
	r, err := scanRepo(s.Pool.QueryRow(ctx, `SELECT `+sqlcore.RepoColumns+` FROM repos WHERE path = $1`, path))
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.Repo{}, s.notFoundOrDeleted(ctx, "native:"+path)
	}
	if err != nil {
		return meta.Repo{}, fmt.Errorf("postgres: read repo: %w", err)
	}
	return r, nil
}

func scanRepo(row pgx.Row) (r meta.Repo, err error) {
	var guards, open string
	if err := row.Scan(&r.Path, &r.Name, &r.Owner, &r.CreatedAt, &r.Home, &r.HomeID, &guards, &open); err != nil {
		return meta.Repo{}, err
	}
	err = sqlcore.DecodeHome(&r, guards, open)
	return r, err
}

func (s *Store) Repos(ctx context.Context) ([]meta.Repo, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+sqlcore.RepoColumns+` FROM repos ORDER BY created_at DESC, path COLLATE "C" DESC`)
	if err != nil {
		return nil, fmt.Errorf("postgres: list repos: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (meta.Repo, error) { return scanRepo(r) })
	if err != nil {
		return nil, fmt.Errorf("postgres: list repos: %w", err)
	}
	return out, nil
}

func (s *Store) Claim(ctx context.Context, id string, epoch uint64, owner, repo string) (meta.Workspace, error) {
	return s.ClaimAs(ctx, id, meta.Claim{Epoch: epoch, Owner: owner, Repo: repo})
}

func (s *Store) At(p meta.Place) meta.Store {
	at := *s
	at.at = p
	return &at
}

func (s *Store) ClaimAs(ctx context.Context, id string, c meta.Claim) (meta.Workspace, error) {
	var w meta.Workspace
	var stored, placement int64
	claimed := false
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			INSERT INTO workspaces (id, repo, owner, epoch, creator, placement, node) VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (id) DO UPDATE SET epoch = GREATEST(workspaces.epoch, EXCLUDED.epoch), creator = `+sqlcore.NextCreator+`,
				placement = `+sqlcore.NextPlacement+`, node = `+sqlcore.NextNode+`
			WHERE workspaces.deleted_at IS NULL AND workspaces.owner = EXCLUDED.owner AND workspaces.repo = EXCLUDED.repo
			RETURNING epoch, placement, node, op, snapshot`, id, c.Repo, c.Owner, int64(c.Epoch), c.Creator, int64(c.Placement), c.Node).Scan(&stored, &placement, &w.Node, &w.Op, &w.Snapshot)
		claimed = err == nil
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	}, c.Repo)
	if err != nil {
		return meta.Workspace{}, opErr("claim", err)
	}
	if claimed {
		w.Epoch, w.Placement = uint64(stored), uint64(placement)
		return w, nil
	}
	return meta.Workspace{}, sqlcore.ClaimLost(ctx, s.probe(), id)
}

func (s *Store) wsFence(ctx context.Context, id string) (meta.Fence, error) {
	var f meta.Fence
	var epoch, placement int64
	err := s.Pool.QueryRow(ctx, `
		SELECT epoch, placement, node, repo, deleted_at IS NOT NULL, EXISTS (SELECT 1 FROM repo_deletions d WHERE d.repo = workspaces.repo)
		FROM workspaces WHERE id = $1`, id).Scan(&epoch, &placement, &f.Node, &f.Repo, &f.Deleted, &f.RepoDeleted)
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.Fence{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.Fence{}, fmt.Errorf("postgres: read workspace: %w", err)
	}
	f.Epoch, f.Placement = uint64(epoch), uint64(placement)
	return f, nil
}

func (s *Store) Live(ctx context.Context, id string, epoch uint64, repo string) (meta.Fence, error) {
	f, err := s.wsFence(ctx, id)
	if err != nil {
		return f, err
	}
	return f, f.Live(epoch, repo, s.at)
}

func (s *Store) Bind(ctx context.Context, id string, epoch uint64, repo string) error {
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE workspaces SET node = $5 WHERE id = $1 AND epoch = $2 AND repo = $3 AND placement = $4 AND placement > 0 AND node = '' AND deleted_at IS NULL`,
			id, int64(epoch), repo, int64(s.at.Placement), s.at.Node)
		return err
	}, repo)
	if err != nil {
		return opErr("bind workspace", err)
	}
	_, err = s.Live(ctx, id, epoch, repo)
	return err
}

func (s *Store) Delete(ctx context.Context, id string) error {
	if _, err := s.Pool.Exec(ctx, `UPDATE workspaces SET deleted_at = COALESCE(deleted_at, now()) WHERE id = $1`, id); err != nil {
		return fmt.Errorf("postgres: delete workspace: %w", err)
	}
	return nil
}

// guard is the fence of every write. $1, $2 and $3 are the workspace, the epoch and the repo, and placement is the
// position of the placement.
func guard(placement int) string {
	return `SELECT id FROM workspaces WHERE id = $1 AND epoch = $2 AND repo = $3 AND deleted_at IS NULL AND ` + placementHolds(placement) + ` FOR SHARE`
}

func placementHolds(param int) string {
	return sqlcore.PlacementHolds(fmt.Sprintf("$%d::bigint", param))
}

// report is one UPDATE that takes the row lock itself: a FOR SHARE guard here would deadlock two concurrent reports.
// A NULL repo matches the stored one.
func (s *Store) report(ctx context.Context, x execer, ws string, epoch, placement uint64, repo any, generation int64, prev, op, snapshot string) (bool, error) {
	tag, err := x.Exec(ctx, `
		UPDATE workspaces SET op = $4, snapshot = $5,
			report_generation = COALESCE(NULLIF($6::bigint, 0), report_generation)
		WHERE id = $1 AND epoch = $2 AND ($3::text IS NULL OR repo = $3) AND deleted_at IS NULL AND `+placementHolds(8)+` AND CASE WHEN $6::bigint > 0
			THEN (report_generation IS NULL OR report_generation <= $6::bigint)
			ELSE op = $7 END`, ws, int64(epoch), repo, op, snapshot, generation, prev, int64(placement))
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

func (s *Store) reportFenced(ctx context.Context, fenceRepo string, ws string, epoch, placement uint64, repo any, generation int64, prev, op, snapshot string) (bool, error) {
	var wrote bool
	err := s.fenced(ctx, func(tx pgx.Tx) (err error) {
		wrote, err = s.report(ctx, tx, ws, epoch, placement, repo, generation, prev, op, snapshot)
		return err
	}, fenceRepo)
	return wrote, opErr("report workspace", err)
}

func (s *Store) Report(ctx context.Context, ws string, epoch uint64, repo string, generation int64, prev, op, snapshot string) error {
	if wrote, err := s.reportFenced(ctx, repo, ws, epoch, s.at.Placement, repo, generation, prev, op, snapshot); wrote || err != nil {
		return err
	}
	return sqlcore.FenceLost(ctx, s.probe(), ws, epoch, s.at.Placement, repo)
}

func (s *Store) Flush(ctx context.Context, ws string, epoch uint64, generation int64, prev, op, snapshot string) error {
	var repo string
	err := s.Pool.QueryRow(ctx, `SELECT repo FROM workspaces WHERE id = $1`, ws).Scan(&repo)
	if s.afterReadHook != nil {
		s.afterReadHook()
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return sqlcore.FlushLost(ctx, s.probe(), ws, epoch)
	}
	if err != nil {
		return fmt.Errorf("postgres: read workspace: %w", err)
	}
	if wrote, err := s.reportFenced(ctx, repo, ws, epoch, 0, nil, generation, prev, op, snapshot); wrote || err != nil {
		return err
	}
	return sqlcore.FlushLost(ctx, s.probe(), ws, epoch)
}

func (s *Store) OpHeads(ctx context.Context, ws string) (meta.OpHeads, error) {
	var h meta.OpHeads
	var epoch int64
	err := s.Pool.QueryRow(ctx, `SELECT epoch, generation, heads FROM op_heads WHERE workspace_id = $1`, ws).Scan(&epoch, &h.Generation, &h.Heads)
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.OpHeads{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.OpHeads{}, fmt.Errorf("postgres: read op heads: %w", err)
	}
	h.Epoch = uint64(epoch)
	return h, nil
}

func (s *Store) SwapOpHeads(ctx context.Context, ws string, epoch uint64, repo string, expect int64, heads []string) (meta.OpHeads, error) {
	var generation int64
	swapped := false
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		var err error
		if expect == 0 {
			err = tx.QueryRow(ctx, `
				INSERT INTO op_heads (workspace_id, epoch, generation, heads)
				SELECT id, $2, 1, $4 FROM workspaces WHERE id = $1 AND epoch = $2 AND repo = $3 AND deleted_at IS NULL AND `+placementHolds(5)+` FOR SHARE
				ON CONFLICT (workspace_id) DO NOTHING
				RETURNING generation`, ws, int64(epoch), repo, heads, int64(s.at.Placement)).Scan(&generation)
		} else {
			err = tx.QueryRow(ctx, `
				WITH guard AS (`+guard(6)+`)
				UPDATE op_heads h SET epoch = $2, generation = h.generation + 1, heads = $5, updated_at = now()
				FROM guard
				WHERE h.workspace_id = guard.id AND h.generation = $4 AND h.epoch <= $2
				RETURNING h.generation`, ws, int64(epoch), repo, expect, heads, int64(s.at.Placement)).Scan(&generation)
		}
		swapped = err == nil
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	}, repo)
	if err != nil {
		return meta.OpHeads{}, opErr("swap op heads", err)
	}
	if swapped {
		return meta.OpHeads{Epoch: epoch, Generation: generation, Heads: heads}, nil
	}
	return meta.OpHeads{}, sqlcore.OpHeadsLost(ctx, s.probe(), ws, epoch, s.at.Placement, repo)
}

func (s *Store) Manifest(ctx context.Context, repo string) (meta.Manifest, error) {
	var m meta.Manifest
	var found bool
	err := s.Pool.QueryRow(ctx, `SELECT COALESCE(m.generation, 0), COALESCE(m.body, ''::bytea), COALESCE(u.bodies, 0), m.repo IS NOT NULL FROM (SELECT $1::text AS repo) r LEFT JOIN pack_manifests m ON m.repo = r.repo LEFT JOIN small_usage u ON u.scope = 'r:' || r.repo`, repo).Scan(&m.Generation, &m.Body, &m.Pending, &found)
	if err != nil {
		return meta.Manifest{}, fmt.Errorf("postgres: read manifest: %w", err)
	}
	if !found && m.Pending == 0 {
		return meta.Manifest{}, meta.ErrNotFound
	}
	return m, nil
}

// ManifestSince is Manifest that leaves Body out when the generation is have, which the caller holds decoded.
func (s *Store) ManifestSince(ctx context.Context, repo string, have int64) (meta.Manifest, error) {
	var m meta.Manifest
	var found bool
	err := s.Pool.QueryRow(ctx, `SELECT COALESCE(m.generation, 0), CASE WHEN m.generation = $2 THEN ''::bytea ELSE COALESCE(m.body, ''::bytea) END, COALESCE(u.bodies, 0), m.repo IS NOT NULL FROM (SELECT $1::text AS repo) r LEFT JOIN pack_manifests m ON m.repo = r.repo LEFT JOIN small_usage u ON u.scope = 'r:' || r.repo`, repo, have).Scan(&m.Generation, &m.Body, &m.Pending, &found)
	if err != nil {
		return meta.Manifest{}, fmt.Errorf("postgres: read manifest: %w", err)
	}
	if !found && m.Pending == 0 {
		return meta.Manifest{}, meta.ErrNotFound
	}
	return m, nil
}

func (s *Store) SwapManifest(ctx context.Context, repo string, expect int64, body []byte) (int64, error) {
	var tag pgconn.CommandTag
	err := s.fenced(ctx, func(tx pgx.Tx) (err error) {
		if expect == 0 {
			tag, err = tx.Exec(ctx, `INSERT INTO pack_manifests (repo, generation, body) VALUES ($1, 1, $2) ON CONFLICT (repo) DO NOTHING`, repo, body)
		} else {
			tag, err = tx.Exec(ctx, `UPDATE pack_manifests SET generation = generation + 1, body = $3, updated_at = now() WHERE repo = $1 AND generation = $2`, repo, expect, body)
		}
		return err
	}, repo)
	if err != nil {
		return 0, opErr("swap manifest", err)
	}
	if tag.RowsAffected() == 0 {
		return 0, meta.ErrManifestStale
	}
	return expect + 1, nil
}

// retire and lockRetired take the rows of pack_retired in the order of the bytes of their keys, because the servers of one
// database write the same rows at the same time. A key without a row has nothing to lock, so a write of rows that can be
// absent goes through retire, and any other write touches only the keys that lockRetired returned.
func retire(ctx context.Context, tx pgx.Tx, repo string, keys []string, at time.Time) error {
	_, err := tx.Exec(ctx, `INSERT INTO pack_retired (repo, key, retired_at) SELECT $1, k, $3 FROM (SELECT DISTINCT k FROM unnest($2::text[]) AS k) AS d ORDER BY k COLLATE "C" ON CONFLICT (repo, key) DO UPDATE SET retired_at = EXCLUDED.retired_at WHERE pack_retired.deleting_at IS NULL`, repo, keys, at)
	return err
}

func lockRetired(ctx context.Context, tx pgx.Tx, repo string, keys []string) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT key FROM pack_retired WHERE repo = $1 AND key = ANY($2::text[]) ORDER BY key COLLATE "C" FOR UPDATE`, repo, keys)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func (s *Store) RetireFiles(ctx context.Context, repo string, keys []string, at time.Time) error {
	return opErr("retire files", s.fenced(ctx, func(tx pgx.Tx) error { return retire(ctx, tx, repo, keys, at) }, repo))
}

func (s *Store) RetiredFiles(ctx context.Context, repo string, retiredBefore, staleBefore time.Time, limit int) ([]meta.Retired, error) {
	rows, err := s.Pool.Query(ctx, `SELECT key, retired_at, deleting_at FROM pack_retired WHERE repo = $1 AND retired_at <= $2 AND (deleting_at IS NULL OR deleting_at <= $3) ORDER BY retired_at, key COLLATE "C" LIMIT $4`, repo, retiredBefore, staleBefore, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres: list retired files: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (meta.Retired, error) {
		var x meta.Retired
		var at *time.Time
		if err := r.Scan(&x.Key, &x.At, &at); err != nil {
			return x, err
		}
		if at != nil {
			x.Deleting, x.DeletingAt = true, *at
		}
		return x, nil
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: list retired files: %w", err)
	}
	return out, nil
}

func (s *Store) BeginDelete(ctx context.Context, repo string, keys []string, now, staleBefore, retiredBefore time.Time) ([]string, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	var out []string
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		held, err := lockRetired(ctx, tx, repo, keys)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `UPDATE pack_retired SET deleting_at = $3 WHERE repo = $1 AND key = ANY($2) AND retired_at <= $5 AND (deleting_at IS NULL OR deleting_at <= $4) RETURNING key`, repo, held, now, staleBefore, retiredBefore)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	}, repo)
	if err != nil {
		return nil, opErr("begin delete", err)
	}
	return out, nil
}

func (s *Store) ForgetRetired(ctx context.Context, repo string, keys []string) error {
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		held, err := lockRetired(ctx, tx, repo, keys)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `DELETE FROM pack_retired WHERE repo = $1 AND key = ANY($2)`, repo, held)
		return err
	})
	if err != nil {
		return fmt.Errorf("postgres: forget retired files: %w", err)
	}
	return nil
}

func (s *Store) ManifestRepos(ctx context.Context) ([]string, error) {
	rows, err := s.Pool.Query(ctx, `SELECT repo FROM pack_manifests m WHERE NOT EXISTS (SELECT 1 FROM repo_deletions d WHERE d.repo = m.repo) ORDER BY repo COLLATE "C"`)
	if err != nil {
		return nil, fmt.Errorf("postgres: list manifest repos: %w", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("postgres: list manifest repos: %w", err)
	}
	return out, nil
}

func (s *Store) Ref(ctx context.Context, repo, name string) (meta.Ref, error) {
	r := meta.Ref{Name: name}
	var home string
	err := s.Pool.QueryRow(ctx, `
		SELECT COALESCE(commit_sha, ''), COALESCE(generation, 0), COALESCE(h.home, '')
		FROM (SELECT `+sqlcore.HomeOf("$1::text")+` AS home) h LEFT JOIN refs ON repo = $1 AND name = $2`, repo, name).Scan(&r.Commit, &r.Generation, &home)
	if err != nil {
		return meta.Ref{}, fmt.Errorf("postgres: read ref: %w", err)
	}
	if home != "" {
		return meta.Ref{}, &meta.HomeElsewhere{Home: home}
	}
	if r.Generation == 0 {
		return meta.Ref{}, meta.ErrNotFound
	}
	return r, nil
}

func (s *Store) Refs(ctx context.Context, repo string) ([]meta.Ref, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT COALESCE(name, ''), COALESCE(commit_sha, ''), COALESCE(generation, 0), COALESCE(h.home, '')
		FROM (SELECT `+sqlcore.HomeOf("$1::text")+` AS home) h LEFT JOIN refs ON repo = $1 AND h.home IS NULL
		ORDER BY name COLLATE "C"`, repo)
	if err != nil {
		return nil, fmt.Errorf("postgres: list refs: %w", err)
	}
	home := ""
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (meta.Ref, error) {
		var ref meta.Ref
		err := r.Scan(&ref.Name, &ref.Commit, &ref.Generation, &home)
		return ref, err
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: list refs: %w", err)
	}
	if home != "" {
		return nil, &meta.HomeElsewhere{Home: home}
	}
	if len(out) == 1 && out[0].Generation == 0 {
		return []meta.Ref{}, nil
	}
	return out, nil
}

// writer is the fence and the event kind of one ref write. A merge write has no workspace, and its guard row keeps
// the parameters $1 and $2 and the placement in use.
type writer struct {
	guard func(placement int) string
	kind  string
}

var (
	nodeWriter  = writer{guard: guard, kind: meta.WriterNode}
	mergeWriter = writer{guard: func(placement int) string {
		return fmt.Sprintf(`SELECT $1::text AS id WHERE $2::bigint >= 0 AND $3::text <> '' AND $%d::bigint >= 0`, placement)
	}, kind: meta.WriterMerge}
)

func (w writer) as(kind string) writer {
	w.kind = kind
	return w
}

func (s *Store) SwapRef(ctx context.Context, ws string, epoch uint64, repo, name string, expect int64, sha string) (meta.Ref, error) {
	return s.swapRef(ctx, nodeWriter, ws, epoch, repo, name, expect, sha, meta.Numbering{}, nil)
}

func (s *Store) MergeRef(ctx context.Context, repo, name string, expect int64, sha string) (meta.Ref, error) {
	return s.swapRef(ctx, mergeWriter, "", 0, repo, name, expect, sha, meta.Numbering{}, nil)
}

func (s *Store) MergeRefNumbered(ctx context.Context, repo, name string, expect int64, sha, kind string, num meta.Numbering, actor *meta.Actor) (meta.Ref, error) {
	return s.swapRef(ctx, mergeWriter.as(kind), "", 0, repo, name, expect, sha, num, actor)
}

func (s *Store) DeleteRef(ctx context.Context, ws string, epoch uint64, repo, name string, expect int64) error {
	return s.deleteRef(ctx, nodeWriter, ws, epoch, repo, name, expect, nil)
}

func (s *Store) MergeDeleteRef(ctx context.Context, repo, name string, expect int64, kind string, actor *meta.Actor) error {
	return s.deleteRef(ctx, mergeWriter.as(kind), "", 0, repo, name, expect, actor)
}

// withEvent runs fn in a transaction that first takes the next event number of the partition from its row in
// event_partitions. The row lock lasts to the commit, so Seq order is commit order within the partition and a reader
// never sees a lower Seq appear after a higher one. Writes to refs of other partitions do not wait for it. The
// number is taken after the fence of the repo and before any other lock, so a write in flight never holds a workspace
// lock while it waits for it. The
// transaction commits only when fn reports a write, so a failed condition leaves no gap.
func (s *Store) withEvent(ctx context.Context, repo, moves string, partition int, fn func(tx pgx.Tx, seq int64) (bool, error)) (bool, error) {
	return s.withEventBy(ctx, func(tx pgx.Tx) error { return s.fenceMove(ctx, tx, repo, moves) }, partition, fn)
}

// withEventBy is withEvent with a fence of the caller.
func (s *Store) withEventBy(ctx context.Context, fence func(tx pgx.Tx) error, partition int, fn func(tx pgx.Tx, seq int64) (bool, error)) (bool, error) {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if err := fence(tx); err != nil {
		return false, err
	}
	var seq int64
	if err := tx.QueryRow(ctx, `UPDATE event_partitions SET seq = seq + 1 WHERE partition = $1 RETURNING seq`, partition).Scan(&seq); err != nil {
		return false, err
	}
	wrote, err := fn(tx, seq)
	if err != nil || !wrote {
		return false, err
	}
	return true, tx.Commit(ctx)
}

// swapRef takes every generation from one sequence, so a deleted and recreated ref never repeats one. The ref write
// and its event commit together.
func (s *Store) swapRef(ctx context.Context, w writer, ws string, epoch uint64, repo, name string, expect int64, sha string, num meta.Numbering, actor *meta.Actor) (meta.Ref, error) {
	var generation int64
	wrote, err := s.withEvent(ctx, repo, sqlcore.MovedRef(expect == 0, name), meta.Partition(repo, name), func(tx pgx.Tx, seq int64) (bool, error) {
		var err error
		if expect == 0 {
			err = tx.QueryRow(ctx, `
				WITH guard AS (`+w.guard(9)+`),
				moved AS (
					INSERT INTO refs (repo, name, commit_sha, generation)
					SELECT $3::text, $4::text, $5::text, nextval('ref_generation') FROM guard
					ON CONFLICT (repo, name) DO NOTHING RETURNING generation)
				INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind)
				SELECT $8::int, $7::bigint, $3::text, $4::text, '', $5::text, moved.generation, $6::text FROM moved
				RETURNING generation`, ws, int64(epoch), repo, name, sha, w.kind, seq, meta.Partition(repo, name), int64(s.at.Placement)).Scan(&generation)
		} else {
			err = tx.QueryRow(ctx, `
				WITH guard AS (`+w.guard(10)+`),
				cur AS (
					SELECT commit_sha FROM refs WHERE repo = $3 AND name = $4 AND generation = $8 AND EXISTS (SELECT 1 FROM guard) FOR UPDATE),
				moved AS (
					UPDATE refs SET commit_sha = $5, generation = nextval('ref_generation'), updated_at = now()
					FROM cur WHERE refs.repo = $3 AND refs.name = $4 AND refs.generation = $8
					RETURNING refs.generation, cur.commit_sha AS old_commit)
				INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind)
				SELECT $9::int, $7::bigint, $3::text, $4::text, moved.old_commit, $5::text, moved.generation, $6::text FROM moved
				RETURNING generation`, ws, int64(epoch), repo, name, sha, w.kind, seq, expect, meta.Partition(repo, name), int64(s.at.Placement)).Scan(&generation)
		}
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if err := applyNumbering(ctx, tx, repo, name, sha, meta.Partition(repo, name), seq, num); err != nil {
			return false, err
		}
		if actor != nil {
			err = insertAudit(ctx, tx, meta.SwapAudit(repo, name, expect, *actor))
		}
		return err == nil, err
	})
	if err != nil {
		return meta.Ref{}, opErr("swap ref", err)
	}
	if wrote {
		return s.numbered(ctx, meta.Ref{Name: name, Commit: sha, Generation: generation}, repo, num), nil
	}
	return meta.Ref{}, sqlcore.RefLost(ctx, s.probe(), w.kind == meta.WriterNode, ws, epoch, s.at.Placement, repo, name)
}

func (s *Store) deleteRef(ctx context.Context, w writer, ws string, epoch uint64, repo, name string, expect int64, actor *meta.Actor) error {
	wrote, err := s.withEvent(ctx, repo, name, meta.Partition(repo, name), func(tx pgx.Tx, seq int64) (bool, error) {
		tag, err := tx.Exec(ctx, `
			WITH guard AS (`+w.guard(9)+`),
			cur AS (
				SELECT commit_sha FROM refs WHERE repo = $3 AND name = $4 AND generation = $5 AND EXISTS (SELECT 1 FROM guard) FOR UPDATE),
			gone AS (
				DELETE FROM refs USING cur WHERE refs.repo = $3 AND refs.name = $4 AND refs.generation = $5
				RETURNING cur.commit_sha AS old_commit)
			INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind)
			SELECT $8::int, $7::bigint, $3::text, $4::text, gone.old_commit, '', $5::bigint, $6::text FROM gone`,
			ws, int64(epoch), repo, name, expect, w.kind, seq, meta.Partition(repo, name), int64(s.at.Placement))
		if err != nil || tag.RowsAffected() != 1 {
			return false, err
		}
		if err := dropLandMeta(ctx, tx, repo, name); err != nil {
			return false, err
		}
		if actor != nil {
			err = insertAudit(ctx, tx, meta.DeleteAudit(repo, name, *actor))
		}
		return err == nil, err
	})
	if err != nil {
		return opErr("delete ref", err)
	}
	if wrote {
		return nil
	}
	return sqlcore.RefLost(ctx, s.probe(), w.kind == meta.WriterNode, ws, epoch, s.at.Placement, repo, name)
}

// dropLandMeta removes the land log, head and lease of a deleted ref in the transaction of the delete.
func dropLandMeta(ctx context.Context, tx pgx.Tx, repo, name string) error {
	for _, table := range sqlcore.RefTables {
		if _, err := tx.Exec(ctx, `DELETE FROM `+table+` WHERE repo = $1 AND ref = $2`, repo, name); err != nil {
			return err
		}
	}
	return nil
}

// UpdateRef compares on the commit of the ref instead of its generation. The write and its event commit together.
func (s *Store) UpdateRef(ctx context.Context, repo, name, old, new, kind string, actor *meta.Actor) (meta.Ref, error) {
	return s.UpdateRefNumbered(ctx, repo, name, old, new, kind, meta.Numbering{}, actor)
}

func (s *Store) UpdateRefNumbered(ctx context.Context, repo, name, old, new, kind string, num meta.Numbering, actor *meta.Actor) (meta.Ref, error) {
	var generation int64
	wrote, err := s.withEvent(ctx, repo, sqlcore.MovedRef(old == "", name), meta.Partition(repo, name), func(tx pgx.Tx, seq int64) (bool, error) {
		part := meta.Partition(repo, name)
		var err error
		switch {
		case new == "":
			err = tx.QueryRow(ctx, `
				WITH gone AS (DELETE FROM refs WHERE repo = $1 AND name = $2 AND commit_sha = $3 RETURNING generation)
				INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind)
				SELECT $6::int, $5::bigint, $1::text, $2::text, $3::text, '', gone.generation, $4::text FROM gone
				RETURNING generation`, repo, name, old, kind, seq, part).Scan(&generation)
		case old == "":
			err = tx.QueryRow(ctx, `
				WITH moved AS (
					INSERT INTO refs (repo, name, commit_sha, generation) VALUES ($1, $2, $3, nextval('ref_generation'))
					ON CONFLICT (repo, name) DO NOTHING RETURNING generation)
				INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind)
				SELECT $6::int, $5::bigint, $1::text, $2::text, '', $3::text, moved.generation, $4::text FROM moved
				RETURNING generation`, repo, name, new, kind, seq, part).Scan(&generation)
		default:
			err = tx.QueryRow(ctx, `
				WITH moved AS (
					UPDATE refs SET commit_sha = $4, generation = nextval('ref_generation'), updated_at = now()
					WHERE repo = $1 AND name = $2 AND commit_sha = $3 RETURNING generation)
				INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind)
				SELECT $7::int, $6::bigint, $1::text, $2::text, $3::text, $4::text, moved.generation, $5::text FROM moved
				RETURNING generation`, repo, name, old, new, kind, seq, part).Scan(&generation)
		}
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if new == "" {
			err = dropLandMeta(ctx, tx, repo, name)
		} else {
			err = applyNumbering(ctx, tx, repo, name, new, part, seq, num)
		}
		if err == nil && actor != nil {
			err = insertAudit(ctx, tx, meta.RefAudit(repo, name, old, new, *actor))
		}
		return err == nil, err
	})
	if err != nil {
		return meta.Ref{}, opErr("update ref", err)
	}
	if wrote {
		return s.numbered(ctx, meta.Ref{Name: name, Commit: new, Generation: generation}, repo, num), nil
	}
	return meta.Ref{}, sqlcore.RefConflict(ctx, s.probe(), repo, name)
}

func (s *Store) PutLayer(ctx context.Context, ws string, epoch uint64, repo string, l meta.Layer) (meta.Layer, error) {
	out := meta.Layer{Key: l.Key}
	stored := false
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `
			INSERT INTO layers (repo, key, tree, files, bytes, base_key)
			SELECT $3, $4, $5, $6, $7, $8 FROM workspaces WHERE id = $1 AND epoch = $2 AND repo = $3 AND deleted_at IS NULL AND `+placementHolds(9)+` FOR SHARE
			ON CONFLICT (repo, key) DO UPDATE SET key = layers.key
			RETURNING tree, files, bytes, created_at, last_used_at, base_key`, ws, int64(epoch), repo, l.Key, l.Tree, l.Files, l.Bytes, l.BaseKey, int64(s.at.Placement)).
			Scan(&out.Tree, &out.Files, &out.Bytes, &out.CreatedAt, &out.LastUsedAt, &out.BaseKey)
		stored = err == nil
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	}, repo)
	if err != nil {
		return meta.Layer{}, opErr("put layer", err)
	}
	if !stored {
		if err := sqlcore.FenceLost(ctx, s.probe(), ws, epoch, s.at.Placement, repo); err != nil {
			return meta.Layer{}, err
		}
		return meta.Layer{}, meta.ErrClaimLost
	}
	out.CreatedAt, out.LastUsedAt = out.CreatedAt.UTC(), out.LastUsedAt.UTC()
	return out, nil
}

func (s *Store) Layer(ctx context.Context, repo, key string) (meta.Layer, error) {
	l := meta.Layer{Key: key}
	err := s.Pool.QueryRow(ctx, `SELECT tree, files, bytes, created_at, last_used_at, base_key FROM layers WHERE repo = $1 AND key = $2`, repo, key).
		Scan(&l.Tree, &l.Files, &l.Bytes, &l.CreatedAt, &l.LastUsedAt, &l.BaseKey)
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.Layer{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.Layer{}, fmt.Errorf("postgres: read layer: %w", err)
	}
	l.CreatedAt, l.LastUsedAt = l.CreatedAt.UTC(), l.LastUsedAt.UTC()
	return l, nil
}

func (s *Store) Layers(ctx context.Context, repo string) ([]meta.Layer, error) {
	rows, err := s.Pool.Query(ctx, `SELECT key, tree, files, bytes, created_at, last_used_at, base_key FROM layers WHERE repo = $1 ORDER BY last_used_at DESC, key COLLATE "C"`, repo)
	if err != nil {
		return nil, fmt.Errorf("postgres: list layers: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (l meta.Layer, err error) {
		err = r.Scan(&l.Key, &l.Tree, &l.Files, &l.Bytes, &l.CreatedAt, &l.LastUsedAt, &l.BaseKey)
		l.CreatedAt, l.LastUsedAt = l.CreatedAt.UTC(), l.LastUsedAt.UTC()
		return l, err
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: list layers: %w", err)
	}
	return out, nil
}

func (s *Store) LayersByBase(ctx context.Context, repo, baseKey string, limit int) ([]meta.Layer, error) {
	if baseKey == "" {
		return nil, nil
	}
	rows, err := s.Pool.Query(ctx, `SELECT key, tree, files, bytes, created_at, last_used_at, base_key FROM layers WHERE repo = $1 AND base_key = $2 ORDER BY last_used_at DESC, key COLLATE "C" LIMIT $3`, repo, baseKey, limit)
	if err != nil {
		return nil, fmt.Errorf("postgres: list layers by base: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (l meta.Layer, err error) {
		err = r.Scan(&l.Key, &l.Tree, &l.Files, &l.Bytes, &l.CreatedAt, &l.LastUsedAt, &l.BaseKey)
		l.CreatedAt, l.LastUsedAt = l.CreatedAt.UTC(), l.LastUsedAt.UTC()
		return l, err
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: list layers by base: %w", err)
	}
	return out, nil
}

func (s *Store) TouchLayer(ctx context.Context, repo, key string, at time.Time) error {
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE layers SET last_used_at = $3 WHERE repo = $1 AND key = $2 AND last_used_at < $3`, repo, key, at)
		return err
	}, repo)
	return opErr("touch layer", err)
}

func (s *Store) DeleteLayerIfUnused(ctx context.Context, repo, key string, lastUsed time.Time) error {
	if _, err := s.Pool.Exec(ctx, `DELETE FROM layers WHERE repo = $1 AND key = $2 AND last_used_at <= $3`, repo, key, lastUsed); err != nil {
		return fmt.Errorf("postgres: delete unused layer: %w", err)
	}
	return nil
}

func (s *Store) DeleteLayer(ctx context.Context, repo, key string) error {
	if _, err := s.Pool.Exec(ctx, `DELETE FROM layers WHERE repo = $1 AND key = $2`, repo, key); err != nil {
		return fmt.Errorf("postgres: delete layer: %w", err)
	}
	return nil
}
