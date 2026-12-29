package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/meta"
)

var _ smallstore.Store = (*Store)(nil)

type decision struct {
	smallstore.Receipt
	expires int64
}

func readDecision(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, ws, id string) (decision, bool, error) {
	var d decision
	var epoch int64
	var heads string
	err := q.QueryRowContext(ctx, `SELECT digest, epoch, generation, heads, expires_at FROM write_decisions WHERE workspace_id = ? AND id = ?`, ws, id).
		Scan(&d.Digest, &epoch, &d.Generation, &heads, &d.expires)
	if errors.Is(err, sql.ErrNoRows) {
		return decision{}, false, nil
	}
	if err != nil {
		return decision{}, false, err
	}
	d.ID, d.Epoch = id, uint64(epoch)
	return d, true, json.Unmarshal([]byte(heads), &d.Heads)
}

func (s *Store) CommitSmall(ctx context.Context, c smallstore.Commit) (smallstore.Receipt, error) {
	if err := c.Validate(); err != nil {
		return smallstore.Receipt{}, err
	}
	rawHeads, err := json.Marshal(c.Heads)
	if err != nil {
		return smallstore.Receipt{}, fmt.Errorf("sqlite: commit small: %w", err)
	}
	var rec smallstore.Receipt
	err = inTx(ctx, s.db, func(tx *sql.Tx) error {
		var dead bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = ?)`, c.Repo).Scan(&dead); err != nil {
			return err
		}
		if dead {
			return meta.ErrRepoDeleted
		}
		var epoch, placement int64
		var repo string
		var deleted bool
		err := tx.QueryRowContext(ctx, `SELECT epoch, placement, repo, deleted_at IS NOT NULL FROM workspaces WHERE id = ?`, c.Workspace).Scan(&epoch, &placement, &repo, &deleted)
		if errors.Is(err, sql.ErrNoRows) {
			return meta.ErrClaimLost
		}
		if err != nil {
			return err
		}
		if deleted {
			return meta.ErrGone
		}
		if repo != c.Repo {
			return meta.ErrWrongRepo
		}
		prior, found, err := readDecision(ctx, tx, c.Workspace, c.ID)
		if err != nil {
			return err
		}
		if found {
			switch {
			case prior.Digest != c.Digest || prior.Epoch != c.Epoch:
				return smallstore.ErrRefused
			case c.Now.UnixMicro() >= prior.expires:
				return smallstore.ErrExpired
			}
			prior.Repeat = true
			rec = prior.Receipt
			return nil
		}
		if uint64(epoch) != c.Epoch || c.Placement != 0 && uint64(placement) != c.Placement {
			return meta.ErrClaimLost
		}
		if err := checkHeads(ctx, tx, c); err != nil {
			return err
		}
		if err := charge(ctx, tx, "r:"+c.Repo, c.Limits.RepoBodies, c.Limits.RepoBytes, len(c.Body)); err != nil {
			return err
		}
		if err := charge(ctx, tx, "w:"+c.Workspace, c.Limits.WorkspaceBodies, c.Limits.WorkspaceBytes, len(c.Body)); err != nil {
			return err
		}
		gen, now := c.Expect+1, c.Now.UnixMicro()
		if _, err := tx.ExecContext(ctx, `INSERT INTO small_bodies (workspace_id, generation, repo, digest, bytes, body, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			c.Workspace, gen, c.Repo, c.Digest, len(c.Body), c.StoredBody(), now); err != nil {
			return err
		}
		for _, it := range c.Items {
			if _, err := tx.ExecContext(ctx, `INSERT INTO small_locators (scope, kind, object_id, workspace_id, generation, off, len) VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT (scope, kind, object_id) DO NOTHING`,
				it.Scope(c.Repo, c.Workspace), it.Kind, it.ID, c.Workspace, gen, it.Offset, it.Length); err != nil {
				return err
			}
		}
		if c.Expect == 0 {
			_, err = tx.ExecContext(ctx, `INSERT INTO op_heads (workspace_id, epoch, generation, heads, updated_at) VALUES (?, ?, 1, ?, ?)`, c.Workspace, int64(c.Epoch), string(rawHeads), now)
		} else {
			_, err = tx.ExecContext(ctx, `UPDATE op_heads SET epoch = ?2, generation = generation + 1, heads = ?3, updated_at = ?4 WHERE workspace_id = ?1`, c.Workspace, int64(c.Epoch), string(rawHeads), now)
		}
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO write_decisions (workspace_id, id, digest, epoch, generation, heads, created_at, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			c.Workspace, c.ID, c.Digest, int64(c.Epoch), gen, string(rawHeads), now, c.Expires.UnixMicro()); err != nil {
			return err
		}
		rec = smallstore.Receipt{ID: c.ID, Digest: c.Digest, Epoch: c.Epoch, Generation: gen, Heads: c.Heads}
		return nil
	})
	if err != nil {
		var conflict *meta.OpHeadsConflict
		if errors.As(err, &conflict) || errors.Is(err, meta.ErrRepoDeleted) || errors.Is(err, meta.ErrClaimLost) || errors.Is(err, meta.ErrGone) ||
			errors.Is(err, meta.ErrWrongRepo) || errors.Is(err, smallstore.ErrRefused) || errors.Is(err, smallstore.ErrExpired) || errors.Is(err, smallstore.ErrFull) {
			return smallstore.Receipt{}, err
		}
		return smallstore.Receipt{}, fmt.Errorf("sqlite: commit small: %w", err)
	}
	return rec, nil
}

func checkHeads(ctx context.Context, tx *sql.Tx, c smallstore.Commit) error {
	var cur meta.OpHeads
	var epoch int64
	var heads string
	err := tx.QueryRowContext(ctx, `SELECT epoch, generation, heads FROM op_heads WHERE workspace_id = ?`, c.Workspace).Scan(&epoch, &cur.Generation, &heads)
	if errors.Is(err, sql.ErrNoRows) {
		if c.Expect == 0 {
			return nil
		}
		return &meta.OpHeadsConflict{}
	}
	if err != nil {
		return err
	}
	if err := json.Unmarshal([]byte(heads), &cur.Heads); err != nil {
		return err
	}
	cur.Epoch = uint64(epoch)
	if c.Expect == 0 || cur.Generation != c.Expect {
		return &meta.OpHeadsConflict{Current: &cur}
	}
	if cur.Epoch > c.Epoch {
		return meta.ErrClaimLost
	}
	return nil
}

func charge(ctx context.Context, tx *sql.Tx, scope string, bodies, bytes int64, n int) error {
	res, err := tx.ExecContext(ctx, `
		INSERT INTO small_usage (scope, bodies, bytes) SELECT ?1, 1, ?2 WHERE ?2 <= ?4 AND 1 <= ?3
		ON CONFLICT (scope) DO UPDATE SET bodies = bodies + 1, bytes = bytes + ?2
		WHERE bodies + 1 <= ?3 AND bytes + ?2 <= ?4`, scope, int64(n), bodies, bytes)
	if err != nil {
		return err
	}
	if rows, err := res.RowsAffected(); err != nil || rows == 0 {
		if err == nil {
			err = smallstore.ErrFull
		}
		return err
	}
	return nil
}

func (s *Store) SmallOutcome(ctx context.Context, ws, id string) (smallstore.Receipt, error) {
	d, found, err := readDecision(ctx, s.db, ws, id)
	if err != nil {
		return smallstore.Receipt{}, fmt.Errorf("sqlite: read small outcome: %w", err)
	}
	if !found {
		return smallstore.Receipt{}, meta.ErrNotFound
	}
	d.Repeat = true
	return d.Receipt, nil
}

func (s *Store) SmallRead(ctx context.Context, repo, ws string, keys []smallstore.Key) (smallstore.View, error) {
	var v smallstore.View
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		var gone bool
		if err := tx.QueryRowContext(ctx, `
			SELECT COALESCE((SELECT generation FROM pack_manifests WHERE repo = ?1), 0),
				COALESCE((SELECT bodies FROM small_usage WHERE scope = 'r:' || ?1), 0),
				EXISTS (SELECT 1 FROM repo_deletions WHERE repo = ?1)`, repo).Scan(&v.Generation, &v.Pending, &gone); err != nil {
			return err
		}
		if gone {
			return meta.ErrRepoDeleted
		}
		for _, k := range keys {
			var data []byte
			err := tx.QueryRowContext(ctx, `
				SELECT substr(b.body, l.off + 1, l.len) FROM small_locators l JOIN small_bodies b ON b.workspace_id = l.workspace_id AND b.generation = l.generation AND b.repo = ?
				WHERE l.scope = ? AND l.kind = ? AND l.object_id = ? ORDER BY l.generation DESC LIMIT 1`, repo, k.Scope(repo, ws), k.Kind, k.ID).Scan(&data)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return err
			}
			v.Hits = append(v.Hits, smallstore.Hit{Key: k, Data: data})
		}
		return nil
	})
	if errors.Is(err, meta.ErrRepoDeleted) {
		return smallstore.View{}, err
	}
	if err != nil {
		return smallstore.View{}, fmt.Errorf("sqlite: read small: %w", err)
	}
	return v, nil
}

func (s *Store) SmallRepos(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT substr(scope, 3) FROM small_usage WHERE scope LIKE 'r:%' AND bodies > 0 ORDER BY scope`)
	if err != nil {
		return nil, fmt.Errorf("sqlite: list small repos: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var r string
		if err := rows.Scan(&r); err != nil {
			return nil, fmt.Errorf("sqlite: list small repos: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) SmallPending(ctx context.Context, repo string, limit int) ([]smallstore.Body, error) {
	var out []smallstore.Body
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT workspace_id, generation, digest, body FROM small_bodies WHERE repo = ? ORDER BY seq LIMIT ?`, repo, limit)
		if err != nil {
			return err
		}
		for rows.Next() {
			var b smallstore.Body
			if err := rows.Scan(&b.Workspace, &b.Generation, &b.Digest, &b.Body); err != nil {
				_ = rows.Close()
				return err
			}
			out = append(out, b)
		}
		if err := rows.Close(); err != nil {
			return err
		}
		for i := range out {
			lr, err := tx.QueryContext(ctx, `SELECT scope, kind, object_id, off, len FROM small_locators WHERE workspace_id = ? AND generation = ? ORDER BY off, scope, kind, object_id`, out[i].Workspace, out[i].Generation)
			if err != nil {
				return err
			}
			for lr.Next() {
				var it smallstore.Item
				var scope string
				if err := lr.Scan(&scope, &it.Kind, &it.ID, &it.Offset, &it.Length); err != nil {
					_ = lr.Close()
					return err
				}
				it.Workspace = scope == "w:"+out[i].Workspace
				out[i].Items = append(out[i].Items, it)
			}
			if err := lr.Close(); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("sqlite: list small bodies: %w", err)
	}
	return out, nil
}

func (s *Store) SmallRetire(ctx context.Context, repo string, bodies []smallstore.Ref) error {
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		var dead bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = ?)`, repo).Scan(&dead); err != nil {
			return err
		}
		if dead {
			return meta.ErrRepoDeleted
		}
		perWS := map[string][2]int64{}
		var total, n int64
		for _, b := range bodies {
			var bytes int64
			err := tx.QueryRowContext(ctx, `DELETE FROM small_bodies WHERE repo = ? AND workspace_id = ? AND generation = ? RETURNING bytes`, repo, b.Workspace, b.Generation).Scan(&bytes)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `DELETE FROM small_locators WHERE workspace_id = ? AND generation = ?`, b.Workspace, b.Generation); err != nil {
				return err
			}
			u := perWS[b.Workspace]
			perWS[b.Workspace] = [2]int64{u[0] + 1, u[1] + bytes}
			total += bytes
			n++
		}
		if n == 0 {
			return nil
		}
		if _, err := tx.ExecContext(ctx, `UPDATE small_usage SET bodies = bodies - ?2, bytes = bytes - ?3 WHERE scope = 'r:' || ?1`, repo, n, total); err != nil {
			return err
		}
		order := make([]string, 0, len(perWS))
		for w := range perWS {
			order = append(order, w)
		}
		slices.Sort(order)
		for _, w := range order {
			if _, err := tx.ExecContext(ctx, `UPDATE small_usage SET bodies = bodies - ?2, bytes = bytes - ?3 WHERE scope = 'w:' || ?1`, w, perWS[w][0], perWS[w][1]); err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, meta.ErrRepoDeleted) {
		return err
	}
	if err != nil {
		return fmt.Errorf("sqlite: retire small: %w", err)
	}
	return nil
}

func (s *Store) PruneSmallDecisions(ctx context.Context, before time.Time, limit int) (int, error) {
	res, err := s.db.ExecContext(ctx, `DELETE FROM write_decisions WHERE (workspace_id, id) IN (SELECT workspace_id, id FROM write_decisions WHERE expires_at <= ? ORDER BY expires_at LIMIT ?)`, before.UnixMicro(), limit)
	if err != nil {
		return 0, fmt.Errorf("sqlite: prune small decisions: %w", err)
	}
	n, err := res.RowsAffected()
	return int(n), err
}
