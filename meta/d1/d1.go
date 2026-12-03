package d1

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/majorcontext/motte/internal/meta/sqlcore"
	"github.com/majorcontext/motte/meta"
)

// Store keeps the metadata in a D1 database that the proxy at the client's address serves.
type Store struct {
	c *Client
	// pageRows is the rows of one page of a listing; 0 takes the default of each listing.
	pageRows int
}

var _ meta.Store = (*Store)(nil)

// Option changes how Open builds the store.
type Option func(*Store)

// MaxResponse sets the largest response that the store reads, in bytes.
func MaxResponse(n int64) Option { return func(s *Store) { s.c.maxResponse = n } }

// PageRows sets the rows of one page of a listing, in place of the default of each listing.
func PageRows(n int) Option { return func(s *Store) { s.pageRows = n } }

// Open connects to the proxy at url with the bearer secret token and applies the migrations that the database lacks.
func Open(ctx context.Context, url, token string, opts ...Option) (*Store, error) {
	s := &Store{c: NewClient(url, token)}
	for _, o := range opts {
		o(s)
	}
	if err := s.migrate(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return nil }

func (s *Store) Ping(ctx context.Context) error {
	if _, err := s.c.Query(ctx, Q(`SELECT 1`)); err != nil {
		return fmt.Errorf("d1: ping: %w", err)
	}
	return nil
}

func micros() int64 { return time.Now().UnixMicro() }

// write runs the statements of one write as one batch.
func (s *Store) write(ctx context.Context, op string, stmts ...Stmt) ([]Result, error) {
	res, err := s.c.Batch(ctx, stmts)
	if err != nil {
		return nil, fmt.Errorf("d1: %s: %w", op, err)
	}
	return res, nil
}

// read runs one query and returns its rows.
func (s *Store) read(ctx context.Context, op, query string, args ...any) ([]Row, error) {
	res, err := s.c.Query(ctx, Q(query, args...))
	if err != nil {
		return nil, fmt.Errorf("d1: %s: %w", op, err)
	}
	return res.Rows, nil
}

// readOne scans the first row of a query into dst. It returns sql.ErrNoRows, unwrapped, for no row.
func (s *Store) readOne(ctx context.Context, op string, dst []any, query string, args ...any) error {
	rows, err := s.read(ctx, op, query, args...)
	if err != nil {
		return err
	}
	return scanFirst(rows, op, dst)
}

func scanFirst(rows []Row, op string, dst []any) error {
	if len(rows) == 0 {
		return sql.ErrNoRows
	}
	if err := rows[0].Scan(dst...); err != nil {
		return fmt.Errorf("d1: %s: %w", op, err)
	}
	return nil
}

func uniqueViolation(err error) bool {
	var se *StatementError
	return errors.As(err, &se) && strings.Contains(se.Message, "UNIQUE constraint failed")
}

func (s *Store) CreateRepo(ctx context.Context, r meta.Repo, repoText, commit string) error {
	now, part := micros(), meta.Partition(repoText, "main")
	_, err := s.write(ctx, "create repo",
		Q(`INSERT INTO repos (path, name, owner, created_at) VALUES (?, ?, ?, ?)`, r.Path, r.Name, r.Owner, now),
		Q(sqlcore.BumpGeneration),
		Q(`INSERT INTO refs (repo, name, commit_sha, generation, updated_at) VALUES (?, 'main', ?, `+sqlcore.NextGeneration+`, ?)`, repoText, commit, now),
		Q(`INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind, at) VALUES (?1, `+sqlcore.NextSeq("?1")+`, ?2, 'main', '', ?3, `+sqlcore.NextGeneration+`, ?4, ?5)`, part, repoText, commit, meta.WriterOperator, now),
		Q(sqlcore.BumpSeq, part))
	if uniqueViolation(err) {
		return meta.ErrExists
	}
	return err
}

func (s *Store) Repo(ctx context.Context, path string) (meta.Repo, error) {
	var r meta.Repo
	var created int64
	err := s.readOne(ctx, "read repo", []any{&r.Path, &r.Name, &r.Owner, &created}, `SELECT path, name, owner, created_at FROM repos WHERE path = ?`, path)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.Repo{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.Repo{}, err
	}
	r.CreatedAt = time.UnixMicro(created).UTC()
	return r, nil
}

// page returns the rows of the default size of a listing, or the size that PageRows set.
func (s *Store) page(def int) int {
	if s.pageRows > 0 {
		return s.pageRows
	}
	return def
}

// Repos lists in pages by the key of its order, so no response holds all the repos. A repo that a writer adds or removes
// between two pages may be missed or not, as in any listing that is not one snapshot.
func (s *Store) Repos(ctx context.Context) ([]meta.Repo, error) {
	var out []meta.Repo
	created, path, n := int64(MaxInt), "", s.page(2000)
	for {
		rows, err := s.read(ctx, "list repos", `SELECT path, name, owner, created_at FROM repos
			WHERE created_at < ?1 OR (created_at = ?1 AND path < ?2) ORDER BY created_at DESC, path DESC LIMIT ?3`, created, path, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			var r meta.Repo
			if err := row.Scan(&r.Path, &r.Name, &r.Owner, &created); err != nil {
				return nil, fmt.Errorf("d1: list repos: %w", err)
			}
			path = r.Path
			r.CreatedAt = time.UnixMicro(created).UTC()
			out = append(out, r)
		}
		if len(rows) < n {
			return out, nil
		}
	}
}

func (s *Store) Claim(ctx context.Context, id string, epoch uint64, owner, repo string) (meta.Workspace, error) {
	res, err := s.write(ctx, "claim", Q(`
		INSERT INTO workspaces (id, repo, owner, epoch, created_at) VALUES (?1, ?2, ?3, ?4, ?5)
		ON CONFLICT (id) DO UPDATE SET epoch = max(workspaces.epoch, excluded.epoch)
		WHERE workspaces.deleted_at IS NULL AND workspaces.owner = excluded.owner AND workspaces.repo = excluded.repo
		RETURNING epoch, op, snapshot`, id, repo, owner, int64(epoch), micros()))
	if err != nil {
		return meta.Workspace{}, err
	}
	var w meta.Workspace
	var stored int64
	if err := scanFirst(res[0].Rows, "claim", []any{&stored, &w.Op, &w.Snapshot}); err == nil {
		w.Epoch = uint64(stored)
		return w, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return meta.Workspace{}, err
	}
	return meta.Workspace{}, sqlcore.ClaimLost(ctx, s.probe(), id)
}

func (s *Store) fence(ctx context.Context, id string) (meta.Fence, error) {
	var f meta.Fence
	var epoch int64
	err := s.readOne(ctx, "read workspace", []any{&epoch, &f.Repo, &f.Deleted}, `SELECT epoch, repo, deleted_at IS NOT NULL FROM workspaces WHERE id = ?`, id)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.Fence{}, meta.ErrNotFound
	}
	f.Epoch = uint64(epoch)
	return f, err
}

func (s *Store) Live(ctx context.Context, id string, epoch uint64, repo string) error {
	f, err := s.fence(ctx, id)
	if err != nil {
		return err
	}
	return f.Live(epoch, repo)
}

func (s *Store) Delete(ctx context.Context, id string) error {
	_, err := s.write(ctx, "delete workspace", Q(`UPDATE workspaces SET deleted_at = COALESCE(deleted_at, ?) WHERE id = ?`, micros(), id))
	return err
}

// report is one UPDATE. A NULL repo matches the stored one.
func (s *Store) report(ctx context.Context, ws string, epoch uint64, repo any, generation int64, prev, op, snapshot string) (bool, error) {
	res, err := s.write(ctx, "report workspace", Q(`
		UPDATE workspaces SET op = ?4, snapshot = ?5,
			report_generation = COALESCE(NULLIF(?6, 0), report_generation)
		WHERE id = ?1 AND epoch = ?2 AND (?3 IS NULL OR repo = ?3) AND deleted_at IS NULL AND CASE WHEN ?6 > 0
			THEN (report_generation IS NULL OR report_generation <= ?6)
			ELSE op = ?7 END`, ws, int64(epoch), repo, op, snapshot, generation, prev))
	if err != nil {
		return false, err
	}
	return res[0].Changes == 1, nil
}

func (s *Store) Report(ctx context.Context, ws string, epoch uint64, repo string, generation int64, prev, op, snapshot string) error {
	if wrote, err := s.report(ctx, ws, epoch, repo, generation, prev, op, snapshot); wrote || err != nil {
		return err
	}
	return sqlcore.FenceLost(ctx, s.probe(), ws, epoch, repo)
}

func (s *Store) Flush(ctx context.Context, ws string, epoch uint64, generation int64, prev, op, snapshot string) error {
	if wrote, err := s.report(ctx, ws, epoch, nil, generation, prev, op, snapshot); wrote || err != nil {
		return err
	}
	return sqlcore.FlushLost(ctx, s.probe(), ws, epoch)
}
