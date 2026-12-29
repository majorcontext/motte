package d1

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

// Store keeps the metadata in a D1 database that the proxy at the client's address serves.
type Store struct {
	c *Client
	// pageRows is the rows of one page of a listing; 0 takes the default of each listing.
	pageRows int
	at       meta.Place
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

// repoDeleted returns ErrRepoDeleted when a tombstone has the repo text.
func (s *Store) repoDeleted(ctx context.Context, repo string) error {
	var found bool
	if err := s.readOne(ctx, "read tombstone", []any{&found}, `SELECT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = ?)`, repo); err != nil {
		return err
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
	if err := s.readOne(ctx, "read home", []any{&deleted, &home, &fixed}, `SELECT NOT `+sqlcore.NotDeleted("?1")+`, COALESCE(`+sqlcore.HomeOf("?1")+`, ''), ?2 <> '' AND NOT `+sqlcore.NotFixed("?1", "?2"), repo, moves); err != nil {
		return err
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
	if err := s.readOne(ctx, "read move", []any{&held}, sqlcore.Held, repo, now); err != nil {
		return err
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

func uniqueViolation(err error) bool {
	var se *StatementError
	return errors.As(err, &se) && strings.Contains(se.Message, "UNIQUE constraint failed")
}

func (s *Store) CreateRepo(ctx context.Context, r meta.Repo, repoText, commit string) error {
	now, part := micros(), meta.Partition(repoText, "main")
	alive := sqlcore.NotDeleted("?2")
	stmts := []Stmt{
		Q(`INSERT INTO repos (path, name, owner, created_at, home, home_guards) SELECT ?1, ?3, ?4, ?5, NULLIF(?6, ''), ?7 WHERE `+alive, r.Path, repoText, r.Name, r.Owner, now, r.Home, sqlcore.EncodeGuards(r.Guards)),
		Q(sqlcore.BumpGeneration),
		Q(`INSERT INTO refs (repo, name, commit_sha, generation, updated_at) SELECT ?2, 'main', ?3, `+sqlcore.NextGeneration+`, ?5 WHERE `+alive, r.Path, repoText, commit, meta.WriterOperator, now),
		Q(`INSERT INTO events (partition, seq, repo, ref, old_commit, new_commit, generation, kind, at) SELECT ?1, `+sqlcore.NextSeq("?1")+`, ?2, 'main', '', ?3, `+sqlcore.NextGeneration+`, ?4, ?5 WHERE `+alive, part, repoText, commit, meta.WriterOperator, now),
		Q(sqlcore.BumpSeq, part),
	}
	if r.Home != "" {
		stmts = stmts[:1]
	}
	res, err := s.write(ctx, "create repo", stmts...)
	if uniqueViolation(err) {
		return meta.ErrExists
	}
	if err == nil && res[0].Changes == 0 {
		return meta.ErrRepoDeleted
	}
	return err
}

func (s *Store) Repo(ctx context.Context, path string) (meta.Repo, error) {
	var r meta.Repo
	var created int64
	var guards, open string
	err := s.readOne(ctx, "read repo", []any{&r.Path, &r.Name, &r.Owner, &created, &r.Home, &r.HomeID, &guards, &open}, `SELECT `+sqlcore.RepoColumns+` FROM repos WHERE path = ?`, path)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.Repo{}, s.lostOr(ctx, "native:"+path, func() error { return meta.ErrNotFound })
	}
	if err != nil {
		return meta.Repo{}, err
	}
	r.CreatedAt = time.UnixMicro(created).UTC()
	err = sqlcore.DecodeHome(&r, guards, open)
	return r, err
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
		rows, err := s.read(ctx, "list repos", `SELECT `+sqlcore.RepoColumns+` FROM repos
			WHERE created_at < ?1 OR (created_at = ?1 AND path < ?2) ORDER BY created_at DESC, path DESC LIMIT ?3`, created, path, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			var r meta.Repo
			var guards, open string
			if err := row.Scan(&r.Path, &r.Name, &r.Owner, &created, &r.Home, &r.HomeID, &guards, &open); err != nil {
				return nil, fmt.Errorf("d1: list repos: %w", err)
			}
			if err := sqlcore.DecodeHome(&r, guards, open); err != nil {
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
	return s.ClaimAs(ctx, id, meta.Claim{Epoch: epoch, Owner: owner, Repo: repo})
}

func (s *Store) At(p meta.Place) meta.Store {
	at := *s
	at.at = p
	return &at
}

func (s *Store) ClaimAs(ctx context.Context, id string, c meta.Claim) (meta.Workspace, error) {
	res, err := s.write(ctx, "claim", Q(`
		INSERT INTO workspaces (id, repo, owner, epoch, created_at, creator, placement, node) SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8 WHERE `+sqlcore.NotDeleted("?2")+`
		ON CONFLICT (id) DO UPDATE SET epoch = max(workspaces.epoch, excluded.epoch), creator = `+sqlcore.NextCreator+`,
			placement = `+sqlcore.NextPlacement+`, node = `+sqlcore.NextNode+`
		WHERE workspaces.deleted_at IS NULL AND workspaces.owner = excluded.owner AND workspaces.repo = excluded.repo
		RETURNING epoch, placement, node, op, snapshot`, id, c.Repo, c.Owner, c.Epoch, micros(), c.Creator, int64(c.Placement), c.Node))
	if err != nil {
		return meta.Workspace{}, err
	}
	var w meta.Workspace
	var stored, placement int64
	if err := scanFirst(res[0].Rows, "claim", []any{&stored, &placement, &w.Node, &w.Op, &w.Snapshot}); err == nil {
		w.Epoch, w.Placement = uint64(stored), uint64(placement)
		return w, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return meta.Workspace{}, err
	}
	return meta.Workspace{}, s.lostOr(ctx, c.Repo, func() error { return sqlcore.ClaimLost(ctx, s.probe(), id) })
}

func (s *Store) fence(ctx context.Context, id string) (meta.Fence, error) {
	var f meta.Fence
	var epoch, placement int64
	err := s.readOne(ctx, "read workspace", []any{&epoch, &placement, &f.Node, &f.Repo, &f.Deleted, &f.RepoDeleted}, `SELECT epoch, placement, node, repo, deleted_at IS NOT NULL, NOT `+sqlcore.NotDeleted("workspaces.repo")+` FROM workspaces WHERE id = ?`, id)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.Fence{}, meta.ErrNotFound
	}
	f.Epoch, f.Placement = uint64(epoch), uint64(placement)
	return f, err
}

func (s *Store) Live(ctx context.Context, id string, epoch uint64, repo string) (meta.Fence, error) {
	f, err := s.fence(ctx, id)
	if err != nil {
		return f, err
	}
	return f, f.Live(epoch, repo, s.at)
}

func (s *Store) Bind(ctx context.Context, id string, epoch uint64, repo string) error {
	if _, err := s.write(ctx, "bind workspace", Q(sqlcore.BindNode, id, int64(epoch), repo, int64(s.at.Placement), s.at.Node)); err != nil {
		return err
	}
	_, err := s.Live(ctx, id, epoch, repo)
	return err
}

func (s *Store) Delete(ctx context.Context, id string) error {
	_, err := s.write(ctx, "delete workspace", Q(`UPDATE workspaces SET deleted_at = COALESCE(deleted_at, ?) WHERE id = ?`, micros(), id))
	return err
}

// report is one UPDATE. A NULL repo matches the stored one.
func (s *Store) report(ctx context.Context, ws string, epoch, placement uint64, repo any, generation int64, prev, op, snapshot string) (bool, error) {
	res, err := s.write(ctx, "report workspace", Q(`
		UPDATE workspaces SET op = ?4, snapshot = ?5,
			report_generation = COALESCE(NULLIF(?6, 0), report_generation)
		WHERE id = ?1 AND epoch = ?2 AND (?3 IS NULL OR repo = ?3) AND deleted_at IS NULL AND `+sqlcore.PlacementHolds("?8")+` AND `+sqlcore.NotDeleted("workspaces.repo")+` AND CASE WHEN ?6 > 0
			THEN (report_generation IS NULL OR report_generation <= ?6)
			ELSE op = ?7 END`, ws, epoch, repo, op, snapshot, generation, prev, int64(placement)))
	if err != nil {
		return false, err
	}
	return res[0].Changes == 1, nil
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
