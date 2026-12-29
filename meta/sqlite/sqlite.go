// Package sqlite is the SQLite backend of meta.Store, for tests and for a
// service that runs with no other process. It uses a pure Go driver, so a
// binary that imports it builds with CGO disabled. One process uses one
// database file.
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

// Store keeps the metadata in one SQLite database.
type Store struct {
	db    *sql.DB
	cache *stmtCache
	at    meta.Place
}

var _ meta.Store = (*Store)(nil)

// Memory is the path of a database that lives as long as its Store.
const Memory = ":memory:"

// Open opens the database file at path, or creates it, and applies the migrations. A memory database copies a migrated
// image instead.
func Open(ctx context.Context, path string) (*Store, error) {
	if path != Memory {
		seedFile(path)
	}
	db, cache, err := open(path)
	if err != nil {
		return nil, err
	}
	if path == Memory {
		err = restoreMemoryImage(ctx, db)
	} else {
		err = migrate(ctx, db)
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	cache.on.Store(true)
	return &Store{db: db, cache: cache}, nil
}

func seedFile(path string) {
	img, err := memoryImage()
	if err != nil {
		return
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".seed-*")
	if err != nil {
		return
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(img); err != nil {
		_ = tmp.Close()
		return
	}
	if err := tmp.Close(); err != nil {
		return
	}
	_ = os.Link(tmp.Name(), path)
}

func open(path string) (*sql.DB, *stmtCache, error) {
	escaped := strings.NewReplacer("%", "%25", "?", "%3f", "#", "%23").Replace(path)
	cache, err := newStmtCache("file:" + escaped + "?_txlock=immediate&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)")
	if err != nil {
		return nil, nil, fmt.Errorf("sqlite: open: %w", err)
	}
	db := sql.OpenDB(cache)
	// One connection orders every write, and keeps an in-memory database alive.
	db.SetMaxOpenConns(1)
	return db, cache, nil
}

type serializer interface {
	Serialize() ([]byte, error)
	Deserialize([]byte) error
}

// memoryImage is a migrated empty database. A new in-memory database copies it, because the parse of the migrations
// costs much more than the copy, and tests open many in-memory databases.
var memoryImage = sync.OnceValues(func() ([]byte, error) {
	ctx := context.Background()
	db, _, err := open(Memory)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	if err := migrate(ctx, db); err != nil {
		return nil, err
	}
	var img []byte
	err = rawConn(ctx, db, func(c serializer) (err error) { img, err = c.Serialize(); return err })
	return img, err
})

func restoreMemoryImage(ctx context.Context, db *sql.DB) error {
	img, err := memoryImage()
	if err != nil {
		return err
	}
	return rawConn(ctx, db, func(c serializer) error { return c.Deserialize(img) })
}

func rawConn(ctx context.Context, db *sql.DB, fn func(serializer) error) error {
	c, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("sqlite: open: %w", err)
	}
	defer c.Close()
	return c.Raw(func(dc any) error {
		s, ok := dc.(serializer)
		if !ok {
			return fmt.Errorf("sqlite: driver connection %T cannot serialize", dc)
		}
		return fn(s)
	})
}

// Close returns after every connection is closed, so the files of the database are not in use.
func (s *Store) Close() error {
	err := s.db.Close()
	s.cache.sealAndWait()
	return err
}

func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func inTx(ctx context.Context, db *sql.DB, fn func(tx *sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func micros() int64 { return time.Now().UnixMicro() }

func uniqueViolation(err error) bool {
	var se *sqlite.Error
	if !errors.As(err, &se) {
		return false
	}
	c := se.Code()
	return c == sqlite3.SQLITE_CONSTRAINT_PRIMARYKEY || c == sqlite3.SQLITE_CONSTRAINT_UNIQUE
}

func (s *Store) CreateRepo(ctx context.Context, r meta.Repo, repoText, commit string) error {
	now := micros()
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `INSERT INTO repos (path, name, owner, created_at, home, home_guards) SELECT ?1, ?2, ?3, ?4, NULLIF(?6, ''), ?7 WHERE `+sqlcore.NotDeleted("?5"), r.Path, r.Name, r.Owner, now, repoText, r.Home, sqlcore.EncodeGuards(r.Guards))
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return meta.ErrRepoDeleted
		}
		if r.Home != "" {
			return nil
		}
		if _, err := tx.ExecContext(ctx, sqlcore.BumpGeneration); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO refs (repo, name, commit_sha, generation, updated_at) VALUES (?, 'main', ?, `+sqlcore.NextGeneration+`, ?)`, repoText, commit, now); err != nil {
			return err
		}
		part := meta.Partition(repoText, "main")
		if _, err := tx.ExecContext(ctx, `INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind, at) VALUES (?1, `+sqlcore.NextSeq("?1")+`, ?2, 'main', '', ?3, `+sqlcore.NextGeneration+`, ?4, ?5)`, part, repoText, commit, meta.WriterOperator, now); err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, sqlcore.BumpSeq, part)
		return err
	})
	if uniqueViolation(err) {
		return meta.ErrExists
	}
	if err != nil {
		return fmt.Errorf("sqlite: create repo: %w", err)
	}
	return nil
}

func (s *Store) Repo(ctx context.Context, path string) (meta.Repo, error) {
	r, err := scanRepo(s.db.QueryRowContext(ctx, `SELECT `+sqlcore.RepoColumns+` FROM repos WHERE path = ?`, path))
	if errors.Is(err, sql.ErrNoRows) {
		return meta.Repo{}, s.lostOr(ctx, "native:"+path, func() error { return meta.ErrNotFound })
	}
	if err != nil {
		return meta.Repo{}, fmt.Errorf("sqlite: read repo: %w", err)
	}
	return r, nil
}

func scanRepo(row interface{ Scan(...any) error }) (r meta.Repo, err error) {
	var created int64
	var guards, open string
	if err := row.Scan(&r.Path, &r.Name, &r.Owner, &created, &r.Home, &r.HomeID, &guards, &open); err != nil {
		return meta.Repo{}, err
	}
	r.CreatedAt = time.UnixMicro(created).UTC()
	err = sqlcore.DecodeHome(&r, guards, open)
	return r, err
}

func (s *Store) Repos(ctx context.Context) ([]meta.Repo, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+sqlcore.RepoColumns+` FROM repos ORDER BY created_at DESC, path DESC`)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list repos: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []meta.Repo
	for rows.Next() {
		r, err := scanRepo(rows)
		if err != nil {
			return nil, fmt.Errorf("sqlite: list repos: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list repos: %w", err)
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
	err := s.db.QueryRowContext(ctx, `
		INSERT INTO workspaces (id, repo, owner, epoch, created_at, creator, placement, node) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8 WHERE `+sqlcore.NotDeleted("?2")+`
		ON CONFLICT (id) DO UPDATE SET epoch = max(workspaces.epoch, excluded.epoch), creator = `+sqlcore.NextCreator+`,
			placement = `+sqlcore.NextPlacement+`, node = `+sqlcore.NextNode+`
		WHERE workspaces.deleted_at IS NULL AND workspaces.owner = excluded.owner AND workspaces.repo = excluded.repo
		RETURNING epoch, placement, node, op, snapshot`, id, c.Repo, c.Owner, int64(c.Epoch), micros(), c.Creator, int64(c.Placement), c.Node).Scan(&stored, &placement, &w.Node, &w.Op, &w.Snapshot)
	if err == nil {
		w.Epoch, w.Placement = uint64(stored), uint64(placement)
		return w, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return meta.Workspace{}, fmt.Errorf("sqlite: claim: %w", err)
	}
	return meta.Workspace{}, s.lostOr(ctx, c.Repo, func() error { return sqlcore.ClaimLost(ctx, s.probe(), id) })
}

func (s *Store) fence(ctx context.Context, id string) (meta.Fence, error) {
	var f meta.Fence
	var epoch, placement int64
	err := s.db.QueryRowContext(ctx, `SELECT epoch, placement, node, repo, deleted_at IS NOT NULL, NOT `+sqlcore.NotDeleted("workspaces.repo")+` FROM workspaces WHERE id = ?`, id).Scan(&epoch, &placement, &f.Node, &f.Repo, &f.Deleted, &f.RepoDeleted)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.Fence{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.Fence{}, fmt.Errorf("sqlite: read workspace: %w", err)
	}
	f.Epoch, f.Placement = uint64(epoch), uint64(placement)
	return f, nil
}

func (s *Store) Live(ctx context.Context, id string, epoch uint64, repo string) (meta.Fence, error) {
	f, err := s.fence(ctx, id)
	if err != nil {
		return f, err
	}
	return f, f.Live(epoch, repo, s.at)
}

func (s *Store) Bind(ctx context.Context, id string, epoch uint64, repo string) error {
	if _, err := s.db.ExecContext(ctx, sqlcore.BindNode, id, int64(epoch), repo, int64(s.at.Placement), s.at.Node); err != nil {
		return fmt.Errorf("sqlite: bind workspace: %w", err)
	}
	_, err := s.Live(ctx, id, epoch, repo)
	return err
}

func (s *Store) Delete(ctx context.Context, id string) error {
	if _, err := s.db.ExecContext(ctx, `UPDATE workspaces SET deleted_at = COALESCE(deleted_at, ?) WHERE id = ?`, micros(), id); err != nil {
		return fmt.Errorf("sqlite: delete workspace: %w", err)
	}
	return nil
}

// report is one UPDATE. A NULL repo matches the stored one.
func (s *Store) report(ctx context.Context, ws string, epoch, placement uint64, repo any, generation int64, prev, op, snapshot string) (bool, error) {
	res, err := s.db.ExecContext(ctx, `
		UPDATE workspaces SET op = ?4, snapshot = ?5,
			report_generation = COALESCE(NULLIF(?6, 0), report_generation)
		WHERE id = ?1 AND epoch = ?2 AND (?3 IS NULL OR repo = ?3) AND deleted_at IS NULL AND `+sqlcore.PlacementHolds("?8")+` AND `+sqlcore.NotDeleted("workspaces.repo")+` AND CASE WHEN ?6 > 0
			THEN (report_generation IS NULL OR report_generation <= ?6)
			ELSE op = ?7 END`, ws, int64(epoch), repo, op, snapshot, generation, prev, int64(placement))
	if err != nil {
		return false, fmt.Errorf("sqlite: report workspace: %w", err)
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func (s *Store) Report(ctx context.Context, ws string, epoch uint64, repo string, generation int64, prev, op, snapshot string) error {
	if wrote, err := s.report(ctx, ws, epoch, s.at.Placement, repo, generation, prev, op, snapshot); wrote || err != nil {
		return err
	}
	return s.lostOr(ctx, repo, func() error { return sqlcore.FenceLost(ctx, s.probe(), ws, epoch, s.at.Placement, repo) })
}

func (s *Store) Flush(ctx context.Context, ws string, epoch uint64, generation int64, prev, op, snapshot string) error {
	if wrote, err := s.report(ctx, ws, epoch, 0, nil, generation, prev, op, snapshot); wrote || err != nil {
		return err
	}
	return sqlcore.FlushLost(ctx, s.probe(), ws, epoch)
}

func (s *Store) OpHeads(ctx context.Context, ws string) (meta.OpHeads, error) {
	var h meta.OpHeads
	var epoch int64
	var heads string
	err := s.db.QueryRowContext(ctx, `SELECT epoch, generation, heads FROM op_heads WHERE workspace_id = ?`, ws).Scan(&epoch, &h.Generation, &heads)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.OpHeads{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.OpHeads{}, fmt.Errorf("sqlite: read op heads: %w", err)
	}
	if err := json.Unmarshal([]byte(heads), &h.Heads); err != nil {
		return meta.OpHeads{}, fmt.Errorf("sqlite: read op heads: %w", err)
	}
	h.Epoch = uint64(epoch)
	return h, nil
}

func (s *Store) SwapOpHeads(ctx context.Context, ws string, epoch uint64, repo string, expect int64, heads []string) (meta.OpHeads, error) {
	raw, err := json.Marshal(heads)
	if err != nil {
		return meta.OpHeads{}, fmt.Errorf("sqlite: swap op heads: %w", err)
	}
	var generation int64
	if expect == 0 {
		err = s.db.QueryRowContext(ctx, `
			INSERT INTO op_heads (workspace_id, epoch, generation, heads, updated_at)
			SELECT ?1, ?2, 1, ?4, ?5 WHERE `+sqlcore.FenceHolds("?6")+`
			ON CONFLICT (workspace_id) DO NOTHING
			RETURNING generation`, ws, int64(epoch), repo, string(raw), micros(), int64(s.at.Placement)).Scan(&generation)
	} else {
		err = s.db.QueryRowContext(ctx, `
			UPDATE op_heads SET epoch = ?2, generation = generation + 1, heads = ?5, updated_at = ?6
			WHERE workspace_id = ?1 AND generation = ?4 AND epoch <= ?2 AND `+sqlcore.FenceHolds("?7")+`
			RETURNING generation`, ws, int64(epoch), repo, expect, string(raw), micros(), int64(s.at.Placement)).Scan(&generation)
	}
	if err == nil {
		return meta.OpHeads{Epoch: epoch, Generation: generation, Heads: heads}, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return meta.OpHeads{}, fmt.Errorf("sqlite: swap op heads: %w", err)
	}
	return meta.OpHeads{}, s.lostOr(ctx, repo, func() error { return sqlcore.OpHeadsLost(ctx, s.probe(), ws, epoch, s.at.Placement, repo) })
}

func (s *Store) Manifest(ctx context.Context, repo string) (meta.Manifest, error) {
	var m meta.Manifest
	var found bool
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(m.generation, 0), COALESCE(m.body, x''), COALESCE(u.bodies, 0), m.repo IS NOT NULL FROM (SELECT ?1 AS repo) r LEFT JOIN pack_manifests m ON m.repo = r.repo LEFT JOIN small_usage u ON u.scope = 'r:' || r.repo`, repo).Scan(&m.Generation, &m.Body, &m.Pending, &found)
	if err != nil {
		return meta.Manifest{}, fmt.Errorf("sqlite: read manifest: %w", err)
	}
	if !found && m.Pending == 0 {
		return meta.Manifest{}, meta.ErrNotFound
	}
	return m, nil
}

func (s *Store) SwapManifest(ctx context.Context, repo string, expect int64, body []byte) (int64, error) {
	var res sql.Result
	var err error
	if expect == 0 {
		res, err = s.db.ExecContext(ctx, `INSERT INTO pack_manifests (repo, generation, body, updated_at) SELECT ?1, 1, ?2, ?3 WHERE `+sqlcore.NotDeleted("?1")+` ON CONFLICT (repo) DO NOTHING`, repo, body, micros())
	} else {
		res, err = s.db.ExecContext(ctx, `UPDATE pack_manifests SET generation = generation + 1, body = ?, updated_at = ? WHERE repo = ? AND generation = ? AND `+sqlcore.NotDeleted("pack_manifests.repo"), body, micros(), repo, expect)
	}
	if err != nil {
		return 0, fmt.Errorf("sqlite: swap manifest: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return 0, s.lostOr(ctx, repo, func() error { return meta.ErrManifestStale })
	}
	return expect + 1, nil
}

func (s *Store) RetireFiles(ctx context.Context, repo string, keys []string, at time.Time) error {
	if len(keys) == 0 {
		return nil
	}
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		query := `INSERT INTO pack_retired (repo, key, retired_at) SELECT ?1, ?2, ?3 WHERE ` + sqlcore.NotDeleted("?1") + ` ON CONFLICT (repo, key) DO UPDATE SET retired_at = excluded.retired_at WHERE deleting_at IS NULL`
		for _, k := range keys {
			if _, err := tx.ExecContext(ctx, query, repo, k, at.UnixMicro()); err != nil {
				return err
			}
		}
		var deleted bool
		if err := tx.QueryRowContext(ctx, `SELECT NOT `+sqlcore.NotDeleted("?"), repo).Scan(&deleted); err != nil || !deleted {
			return err
		}
		return meta.ErrRepoDeleted
	})
	if err != nil {
		return fmt.Errorf("sqlite: retire files: %w", err)
	}
	return nil
}

func (s *Store) RetiredFiles(ctx context.Context, repo string, retiredBefore, staleBefore time.Time, limit int) ([]meta.Retired, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT key, retired_at, deleting_at FROM pack_retired WHERE repo = ? AND retired_at <= ? AND (deleting_at IS NULL OR deleting_at <= ?) ORDER BY retired_at, key LIMIT ?`, repo, retiredBefore.UnixMicro(), staleBefore.UnixMicro(), limit)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list retired files: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []meta.Retired
	for rows.Next() {
		var r meta.Retired
		var at int64
		var del sql.NullInt64
		if err := rows.Scan(&r.Key, &at, &del); err != nil {
			return nil, fmt.Errorf("sqlite: list retired files: %w", err)
		}
		r.At = time.UnixMicro(at).UTC()
		if del.Valid {
			r.Deleting, r.DeletingAt = true, time.UnixMicro(del.Int64).UTC()
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list retired files: %w", err)
	}
	return out, nil
}

func (s *Store) BeginDelete(ctx context.Context, repo string, keys []string, now, staleBefore, retiredBefore time.Time) ([]string, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	var out []string
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		out = out[:0]
		query := `UPDATE pack_retired SET deleting_at = ?1 WHERE repo = ?2 AND key = ?3 AND retired_at <= ?4 AND (deleting_at IS NULL OR deleting_at <= ?5) AND ` + sqlcore.NotDeleted("?2")
		for _, k := range keys {
			res, err := tx.ExecContext(ctx, query, now.UnixMicro(), repo, k, retiredBefore.UnixMicro(), staleBefore.UnixMicro())
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n > 0 {
				out = append(out, k)
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("sqlite: begin delete: %w", err)
	}
	if err := s.repoDeleted(ctx, repo); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *Store) ForgetRetired(ctx context.Context, repo string, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		query := `DELETE FROM pack_retired WHERE repo = ? AND key = ?`
		for _, k := range keys {
			if _, err := tx.ExecContext(ctx, query, repo, k); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("sqlite: forget retired files: %w", err)
	}
	return nil
}

func (s *Store) ManifestRepos(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT repo FROM pack_manifests WHERE `+sqlcore.NotDeleted("pack_manifests.repo")+` ORDER BY repo`)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list manifest repos: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var r string
		if err := rows.Scan(&r); err != nil {
			return nil, fmt.Errorf("sqlite: list manifest repos: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list manifest repos: %w", err)
	}
	return out, nil
}

func (s *Store) Ref(ctx context.Context, repo, name string) (meta.Ref, error) {
	r := meta.Ref{Name: name}
	var home string
	err := s.db.QueryRowContext(ctx, sqlcore.RefQuery, repo, name).Scan(&r.Commit, &r.Generation, &home)
	if err != nil {
		return meta.Ref{}, fmt.Errorf("sqlite: read ref: %w", err)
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
	rows, err := s.db.QueryContext(ctx, sqlcore.RefsQuery+` ORDER BY name`, repo, "")
	if err != nil {
		return nil, fmt.Errorf("sqlite: list refs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []meta.Ref
	for rows.Next() {
		var r meta.Ref
		var home string
		if err := rows.Scan(&r.Name, &r.Commit, &r.Generation, &home); err != nil {
			return nil, fmt.Errorf("sqlite: list refs: %w", err)
		}
		if home != "" {
			return nil, &meta.HomeElsewhere{Home: home}
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list refs: %w", err)
	}
	return out, nil
}

// writer is the guard condition of a ref write and the kind of its event. A merge write has no workspace.
type writer struct {
	fence func(placement string) string
	kind  string
}

var (
	nodeWriter = writer{fence: func(placement string) string {
		return sqlcore.FenceHolds(placement) + ` AND ` + sqlcore.HomeOf("?3") + ` IS NULL`
	}, kind: meta.WriterNode}
	mergeWriter = writer{fence: func(string) string { return sqlcore.OwnsRefs("?3") }, kind: meta.WriterMerge}
)

// creates is the condition of a write of a ref of the repo ?3 at the time in the parameter now, under the placement in its parameter, and moves of one that
// moves or deletes the ref ?4.
func (w writer) creates(now, placement string) string {
	return w.fence(placement) + ` AND ` + sqlcore.NotHeld("?3", now)
}
func (w writer) moves(now, placement string) string {
	return w.creates(now, placement) + ` AND ` + sqlcore.NotFixed("?3", "?4")
}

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

func (s *Store) DeleteRef(ctx context.Context, ws string, epoch uint64, repo, name string, expect int64) error {
	return s.deleteRef(ctx, nodeWriter, ws, epoch, repo, name, expect, nil)
}

func (s *Store) MergeDeleteRef(ctx context.Context, repo, name string, expect int64, kind string, actor *meta.Actor) error {
	return s.deleteRef(ctx, mergeWriter.as(kind), "", 0, repo, name, expect, actor)
}

// swapRef takes every generation from the row 'ref_generation' of counters, which the same transaction increments, so
// a deleted and recreated ref never repeats one. The event insert has the condition of the ref write and runs first;
// a ref write that changes no row rolls the transaction back, and the event with it.
func (s *Store) swapRef(ctx context.Context, w writer, ws string, epoch uint64, repo, name string, expect int64, sha string, num meta.Numbering, actor *meta.Actor) (meta.Ref, error) {
	var generation int64
	now := micros()
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		args := []any{ws, int64(epoch), repo, name, sha, expect, now, w.kind, meta.Partition(repo, name), int64(s.at.Placement)}
		if _, err := tx.ExecContext(ctx, sqlcore.BumpGeneration); err != nil {
			return err
		}
		if expect == 0 {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind, at)
				SELECT ?9, `+sqlcore.NextSeq("?9")+`, ?3, ?4, '', ?5, `+sqlcore.NextGeneration+`, ?8, ?7
				WHERE `+w.creates("?7", "?10")+` AND NOT EXISTS (SELECT 1 FROM refs WHERE repo = ?3 AND name = ?4)`, args...); err != nil {
				return err
			}
			if actor != nil {
				if err := refAudit(ctx, tx, meta.Partition(repo, name), now, meta.SwapAudit(repo, name, expect, *actor)); err != nil {
					return err
				}
			}
			if _, err := tx.ExecContext(ctx, sqlcore.BumpSeq, args[8]); err != nil {
				return err
			}
			if err := tx.QueryRowContext(ctx, `
				INSERT INTO refs (repo, name, commit_sha, generation, updated_at)
				SELECT ?3, ?4, ?5, `+sqlcore.NextGeneration+`, ?7 WHERE `+w.creates("?7", "?10")+`
				ON CONFLICT (repo, name) DO NOTHING
				RETURNING generation`, args...).Scan(&generation); err != nil {
				return err
			}
			return execStmts(ctx, tx, sqlcore.PositionStmts(meta.Partition(repo, name), repo, name, sha, num))
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind, at)
			SELECT ?9, `+sqlcore.NextSeq("?9")+`, ?3, ?4, commit_sha, ?5, `+sqlcore.NextGeneration+`, ?8, ?7
			FROM refs WHERE repo = ?3 AND name = ?4 AND generation = ?6 AND `+w.moves("?7", "?10"), args...); err != nil {
			return err
		}
		if actor != nil {
			if err := refAudit(ctx, tx, meta.Partition(repo, name), now, meta.SwapAudit(repo, name, expect, *actor)); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, sqlcore.BumpSeq, args[8]); err != nil {
			return err
		}
		if err := tx.QueryRowContext(ctx, `
			UPDATE refs SET commit_sha = ?5, generation = `+sqlcore.NextGeneration+`, updated_at = ?7
			WHERE repo = ?3 AND name = ?4 AND generation = ?6 AND `+w.moves("?7", "?10")+`
			RETURNING generation`, args...).Scan(&generation); err != nil {
			return err
		}
		return execStmts(ctx, tx, sqlcore.PositionStmts(meta.Partition(repo, name), repo, name, sha, num))
	})
	if err == nil {
		return s.numbered(ctx, meta.Ref{Name: name, Commit: sha, Generation: generation}, repo, num), nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return meta.Ref{}, fmt.Errorf("sqlite: swap ref: %w", err)
	}
	return meta.Ref{}, s.refsLostOr(ctx, repo, sqlcore.MovedRef(expect == 0, name), now, func() error {
		return sqlcore.RefLost(ctx, s.probe(), w.kind == meta.WriterNode, ws, epoch, s.at.Placement, repo, name)
	})
}

func (s *Store) deleteRef(ctx context.Context, w writer, ws string, epoch uint64, repo, name string, expect int64, actor *meta.Actor) error {
	now := micros()
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		args := []any{ws, int64(epoch), repo, name, expect, now, w.kind, meta.Partition(repo, name), int64(s.at.Placement)}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind, at)
			SELECT ?8, `+sqlcore.NextSeq("?8")+`, ?3, ?4, commit_sha, '', ?5, ?7, ?6
			FROM refs WHERE repo = ?3 AND name = ?4 AND generation = ?5 AND `+w.moves("?6", "?9"), args...); err != nil {
			return err
		}
		if actor != nil {
			if err := refAudit(ctx, tx, meta.Partition(repo, name), now, meta.DeleteAudit(repo, name, *actor)); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, sqlcore.BumpSeq, args[7]); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, `DELETE FROM refs WHERE repo = ?3 AND name = ?4 AND generation = ?5 AND `+w.moves("?6", "?9"), args...)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			if err != nil {
				return err
			}
			return sql.ErrNoRows
		}
		return dropLandMeta(ctx, tx, repo, name)
	})
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("sqlite: delete ref: %w", err)
	}
	return s.refsLostOr(ctx, repo, name, now, func() error {
		return sqlcore.RefLost(ctx, s.probe(), w.kind == meta.WriterNode, ws, epoch, s.at.Placement, repo, name)
	})
}

// UpdateRefNumbered compares on the commit of the ref instead of its generation. Its event insert has the condition of
// the write and runs first, as in swapRef.
func (s *Store) UpdateRefNumbered(ctx context.Context, repo, name, old, new, kind string, num meta.Numbering, actor *meta.Actor) (meta.Ref, error) {
	var generation int64
	now := micros()
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		part := meta.Partition(repo, name)
		args := []any{repo, name, old, new, now, kind, part}
		if _, err := tx.ExecContext(ctx, sqlcore.BumpGeneration); err != nil {
			return err
		}
		const insert = `INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind, at) `
		seq := sqlcore.NextSeq("?7")
		alive := sqlcore.OwnsRefs("?1") + ` AND ` + sqlcore.NotHeld("?1", "?5")
		moves := sqlcore.MovesRef("?1", "?2") + ` AND ` + sqlcore.NotHeld("?1", "?5")
		var event, write string
		switch {
		case new == "":
			event = insert + `SELECT ?7, ` + seq + `, ?1, ?2, ?3, '', generation, ?6, ?5 FROM refs WHERE repo = ?1 AND name = ?2 AND commit_sha = ?3 AND ` + moves
			write = `DELETE FROM refs WHERE repo = ?1 AND name = ?2 AND commit_sha = ?3 AND ` + moves + ` RETURNING generation`
		case old == "":
			event = insert + `SELECT ?7, ` + seq + `, ?1, ?2, '', ?4, ` + sqlcore.NextGeneration + `, ?6, ?5 WHERE NOT EXISTS (SELECT 1 FROM refs WHERE repo = ?1 AND name = ?2) AND ` + alive
			write = `INSERT INTO refs (repo, name, commit_sha, generation, updated_at) SELECT ?1, ?2, ?4, ` + sqlcore.NextGeneration + `, ?5 WHERE ` + alive + `
				ON CONFLICT (repo, name) DO NOTHING RETURNING generation`
		default:
			event = insert + `SELECT ?7, ` + seq + `, ?1, ?2, ?3, ?4, ` + sqlcore.NextGeneration + `, ?6, ?5 FROM refs WHERE repo = ?1 AND name = ?2 AND commit_sha = ?3 AND ` + moves
			write = `UPDATE refs SET commit_sha = ?4, generation = ` + sqlcore.NextGeneration + `, updated_at = ?5
				WHERE repo = ?1 AND name = ?2 AND commit_sha = ?3 AND ` + moves + ` RETURNING generation`
		}
		if _, err := tx.ExecContext(ctx, event, args...); err != nil {
			return err
		}
		if actor != nil {
			if err := refAudit(ctx, tx, part, now, meta.RefAudit(repo, name, old, new, *actor)); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, sqlcore.BumpSeq, part); err != nil {
			return err
		}
		if err := tx.QueryRowContext(ctx, write, args...).Scan(&generation); err != nil {
			return err
		}
		if new == "" {
			return dropLandMeta(ctx, tx, repo, name)
		}
		return execStmts(ctx, tx, sqlcore.PositionStmts(part, repo, name, new, num))
	})
	if err == nil {
		return s.numbered(ctx, meta.Ref{Name: name, Commit: new, Generation: generation}, repo, num), nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return meta.Ref{}, fmt.Errorf("sqlite: update ref: %w", err)
	}
	return meta.Ref{}, s.refsLostOr(ctx, repo, sqlcore.MovedRef(old == "", name), now, func() error { return sqlcore.RefConflict(ctx, s.probe(), repo, name) })
}

func (s *Store) PutLayer(ctx context.Context, ws string, epoch uint64, repo string, l meta.Layer) (meta.Layer, error) {
	out := meta.Layer{Key: l.Key}
	var created, used int64
	err := s.db.QueryRowContext(ctx, `
		INSERT INTO layers (repo, key, tree, files, bytes, created_at, last_used_at, base_key)
		SELECT ?3, ?4, ?5, ?6, ?7, ?8, ?8, ?9 WHERE `+sqlcore.FenceHolds("?10")+`
		ON CONFLICT (repo, key) DO UPDATE SET key = layers.key
		RETURNING tree, files, bytes, created_at, last_used_at, base_key`, ws, int64(epoch), repo, l.Key, l.Tree, l.Files, l.Bytes, micros(), l.BaseKey, int64(s.at.Placement)).
		Scan(&out.Tree, &out.Files, &out.Bytes, &created, &used, &out.BaseKey)
	if errors.Is(err, sql.ErrNoRows) {
		if err := s.lostOr(ctx, repo, func() error { return sqlcore.FenceLost(ctx, s.probe(), ws, epoch, s.at.Placement, repo) }); err != nil {
			return meta.Layer{}, err
		}
		return meta.Layer{}, meta.ErrClaimLost
	}
	if err != nil {
		return meta.Layer{}, fmt.Errorf("sqlite: put layer: %w", err)
	}
	out.CreatedAt, out.LastUsedAt = time.UnixMicro(created).UTC(), time.UnixMicro(used).UTC()
	return out, nil
}

func (s *Store) Layer(ctx context.Context, repo, key string) (meta.Layer, error) {
	l := meta.Layer{Key: key}
	var created, used int64
	err := s.db.QueryRowContext(ctx, `SELECT tree, files, bytes, created_at, last_used_at, base_key FROM layers WHERE repo = ? AND key = ?`, repo, key).
		Scan(&l.Tree, &l.Files, &l.Bytes, &created, &used, &l.BaseKey)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.Layer{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.Layer{}, fmt.Errorf("sqlite: read layer: %w", err)
	}
	l.CreatedAt, l.LastUsedAt = time.UnixMicro(created).UTC(), time.UnixMicro(used).UTC()
	return l, nil
}

func (s *Store) Layers(ctx context.Context, repo string) ([]meta.Layer, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT key, tree, files, bytes, created_at, last_used_at, base_key FROM layers WHERE repo = ? ORDER BY last_used_at DESC, key`, repo)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list layers: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []meta.Layer
	for rows.Next() {
		var l meta.Layer
		var created, used int64
		if err := rows.Scan(&l.Key, &l.Tree, &l.Files, &l.Bytes, &created, &used, &l.BaseKey); err != nil {
			return nil, fmt.Errorf("sqlite: list layers: %w", err)
		}
		l.CreatedAt, l.LastUsedAt = time.UnixMicro(created).UTC(), time.UnixMicro(used).UTC()
		out = append(out, l)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list layers: %w", err)
	}
	return out, nil
}

func (s *Store) LayersByBase(ctx context.Context, repo, baseKey string, limit int) ([]meta.Layer, error) {
	if baseKey == "" {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `SELECT key, tree, files, bytes, created_at, last_used_at, base_key FROM layers WHERE repo = ? AND base_key = ? ORDER BY last_used_at DESC, key LIMIT ?`, repo, baseKey, limit)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list layers by base: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []meta.Layer
	for rows.Next() {
		var l meta.Layer
		var created, used int64
		if err := rows.Scan(&l.Key, &l.Tree, &l.Files, &l.Bytes, &created, &used, &l.BaseKey); err != nil {
			return nil, fmt.Errorf("sqlite: list layers by base: %w", err)
		}
		l.CreatedAt, l.LastUsedAt = time.UnixMicro(created).UTC(), time.UnixMicro(used).UTC()
		out = append(out, l)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: list layers by base: %w", err)
	}
	return out, nil
}

func (s *Store) TouchLayer(ctx context.Context, repo, key string, at time.Time) error {
	res, err := s.db.ExecContext(ctx, `UPDATE layers SET last_used_at = ?3 WHERE repo = ?1 AND key = ?2 AND last_used_at < ?3 AND `+sqlcore.NotDeleted("?1"), repo, key, at.UnixMicro())
	if err != nil {
		return fmt.Errorf("sqlite: touch layer: %w", err)
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 {
		return s.repoDeleted(ctx, repo)
	}
	return nil
}

func (s *Store) DeleteLayerIfUnused(ctx context.Context, repo, key string, lastUsed time.Time) error {
	if _, err := s.db.ExecContext(ctx, `DELETE FROM layers WHERE repo = ? AND key = ? AND last_used_at <= ?`, repo, key, lastUsed.UnixMicro()); err != nil {
		return fmt.Errorf("sqlite: delete unused layer: %w", err)
	}
	return nil
}

func (s *Store) DeleteLayer(ctx context.Context, repo, key string) error {
	if _, err := s.db.ExecContext(ctx, `DELETE FROM layers WHERE repo = ? AND key = ?`, repo, key); err != nil {
		return fmt.Errorf("sqlite: delete layer: %w", err)
	}
	return nil
}

// refAudit stores the audit entry of a ref write, only when the event insert just before it changed a row.
func refAudit(ctx context.Context, tx *sql.Tx, part int, now int64, e meta.AuditEntry) error {
	a := e.Actor
	_, err := tx.ExecContext(ctx, sqlcore.RefAuditInsert, part, e.ID, now, e.Route, e.Repo, e.Ref, e.Result,
		a.Principal, a.Device, a.Agent, a.Label, string(a.Class), e.RequestID)
	return err
}
