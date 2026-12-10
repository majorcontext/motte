package postgres

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/meta"
)

var _ smallstore.Store = (*Store)(nil)

func (s *Store) CommitSmall(ctx context.Context, c smallstore.Commit) (smallstore.Receipt, error) {
	if err := c.Validate(); err != nil {
		return smallstore.Receipt{}, err
	}
	var rec smallstore.Receipt
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		var epoch int64
		var repo string
		var deleted bool
		err := tx.QueryRow(ctx, `SELECT epoch, repo, deleted_at IS NOT NULL FROM workspaces WHERE id = $1 FOR UPDATE`, c.Workspace).Scan(&epoch, &repo, &deleted)
		if errors.Is(err, pgx.ErrNoRows) {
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
		prior, found, err := decisionIn(ctx, tx, c.Workspace, c.ID)
		if err != nil {
			return err
		}
		if found {
			switch {
			case prior.Digest != c.Digest || prior.Epoch != c.Epoch:
				return smallstore.ErrRefused
			case !c.Now.Before(prior.expires):
				return smallstore.ErrExpired
			}
			prior.Repeat = true
			rec = prior.Receipt
			return nil
		}
		if uint64(epoch) != c.Epoch {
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
		gen := c.Expect + 1
		if _, err := tx.Exec(ctx, `INSERT INTO small_bodies (workspace_id, generation, repo, digest, bytes, body, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			c.Workspace, gen, c.Repo, c.Digest, len(c.Body), c.Body, c.Now); err != nil {
			return err
		}
		scopes, kinds, ids, offs, lens := locatorColumns(c)
		if _, err := tx.Exec(ctx, `
			INSERT INTO small_locators (scope, kind, object_id, workspace_id, generation, off, len)
			SELECT s, k, i, $1, $2, o, l FROM unnest($3::text[], $4::text[], $5::text[], $6::int[], $7::int[]) AS t(s, k, i, o, l)
			ORDER BY s COLLATE "C", k COLLATE "C", i COLLATE "C"
			ON CONFLICT (scope, kind, object_id) DO NOTHING`,
			c.Workspace, gen, scopes, kinds, ids, offs, lens); err != nil {
			return err
		}
		if c.Expect == 0 {
			_, err = tx.Exec(ctx, `INSERT INTO op_heads (workspace_id, epoch, generation, heads) VALUES ($1, $2, 1, $3)`, c.Workspace, int64(c.Epoch), c.Heads)
		} else {
			_, err = tx.Exec(ctx, `UPDATE op_heads SET epoch = $2, generation = generation + 1, heads = $3, updated_at = now() WHERE workspace_id = $1`, c.Workspace, int64(c.Epoch), c.Heads)
		}
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO write_decisions (workspace_id, id, digest, epoch, generation, heads, created_at, expires_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
			c.Workspace, c.ID, c.Digest, int64(c.Epoch), gen, c.Heads, c.Now, c.Expires); err != nil {
			return err
		}
		rec = smallstore.Receipt{ID: c.ID, Digest: c.Digest, Epoch: c.Epoch, Generation: gen, Heads: c.Heads}
		return nil
	}, c.Repo)
	if err != nil {
		var conflict *meta.OpHeadsConflict
		if errors.As(err, &conflict) {
			return smallstore.Receipt{}, err
		}
		return smallstore.Receipt{}, opErr("commit small", err)
	}
	return rec, nil
}

type decision struct {
	smallstore.Receipt
	expires time.Time
}

func decisionIn(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, ws, id string) (decision, bool, error) {
	var d decision
	var epoch int64
	err := q.QueryRow(ctx, `SELECT digest, epoch, generation, heads, expires_at FROM write_decisions WHERE workspace_id = $1 AND id = $2`, ws, id).
		Scan(&d.Digest, &epoch, &d.Generation, &d.Heads, &d.expires)
	if errors.Is(err, pgx.ErrNoRows) {
		return decision{}, false, nil
	}
	d.ID, d.Epoch = id, uint64(epoch)
	return d, err == nil, err
}

func checkHeads(ctx context.Context, tx pgx.Tx, c smallstore.Commit) error {
	var cur meta.OpHeads
	var epoch int64
	err := tx.QueryRow(ctx, `SELECT epoch, generation, heads FROM op_heads WHERE workspace_id = $1 FOR UPDATE`, c.Workspace).Scan(&epoch, &cur.Generation, &cur.Heads)
	if errors.Is(err, pgx.ErrNoRows) {
		if c.Expect == 0 {
			return nil
		}
		return &meta.OpHeadsConflict{}
	}
	if err != nil {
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

func charge(ctx context.Context, tx pgx.Tx, scope string, bodies, bytes int64, n int) error {
	tag, err := tx.Exec(ctx, `
		INSERT INTO small_usage (scope, bodies, bytes) SELECT $1::text, 1, $2::bigint WHERE $2::bigint <= $4::bigint AND 1 <= $3::bigint
		ON CONFLICT (scope) DO UPDATE SET bodies = small_usage.bodies + 1, bytes = small_usage.bytes + $2
		WHERE small_usage.bodies + 1 <= $3::bigint AND small_usage.bytes + $2::bigint <= $4::bigint`, scope, int64(n), bodies, bytes)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return smallstore.ErrFull
	}
	return nil
}

func locatorColumns(c smallstore.Commit) (scopes, kinds, ids []string, offs, lens []int32) {
	for _, it := range c.Items {
		scopes = append(scopes, it.Scope(c.Repo, c.Workspace))
		kinds = append(kinds, it.Kind)
		ids = append(ids, it.ID)
		offs = append(offs, int32(it.Offset))
		lens = append(lens, int32(it.Length))
	}
	return
}

func (s *Store) SmallOutcome(ctx context.Context, ws, id string) (smallstore.Receipt, error) {
	d, found, err := decisionIn(ctx, s.Pool, ws, id)
	if err != nil {
		return smallstore.Receipt{}, opErr("read small outcome", err)
	}
	if !found {
		return smallstore.Receipt{}, meta.ErrNotFound
	}
	d.Repeat = true
	return d.Receipt, nil
}

func (s *Store) SmallRead(ctx context.Context, repo, ws string, keys []smallstore.Key) (smallstore.View, error) {
	var scopes, kinds, ids []string
	for _, k := range keys {
		scopes = append(scopes, k.Scope(repo, ws))
		kinds = append(kinds, k.Kind)
		ids = append(ids, k.ID)
	}
	rows, err := s.Pool.Query(ctx, `
		WITH m AS (
			SELECT COALESCE((SELECT generation FROM pack_manifests WHERE repo = $1), 0) AS gen,
				COALESCE((SELECT bodies FROM small_usage WHERE scope = 'r:' || $1), 0) AS pending,
				EXISTS (SELECT 1 FROM repo_deletions WHERE repo = $1) AS gone),
		k AS (SELECT * FROM unnest($2::text[], $3::text[], $4::text[]) AS t(scope, kind, id))
		SELECT m.gen, m.pending, m.gone, h.scope, h.kind, h.object_id, h.data
		FROM m LEFT JOIN LATERAL (
			SELECT DISTINCT ON (l.scope, l.kind, l.object_id) l.scope, l.kind, l.object_id, substring(b.body FROM l.off + 1 FOR l.len) AS data
			FROM k JOIN small_locators l ON l.scope = k.scope AND l.kind = k.kind AND l.object_id = k.id
			JOIN small_bodies b ON b.workspace_id = l.workspace_id AND b.generation = l.generation AND b.repo = $1
			ORDER BY l.scope, l.kind, l.object_id, l.generation DESC) h ON true`, repo, scopes, kinds, ids)
	if err != nil {
		return smallstore.View{}, opErr("read small", err)
	}
	defer rows.Close()
	var v smallstore.View
	for rows.Next() {
		var gone bool
		var scope, kind, id *string
		var data []byte
		if err := rows.Scan(&v.Generation, &v.Pending, &gone, &scope, &kind, &id, &data); err != nil {
			return smallstore.View{}, opErr("read small", err)
		}
		if gone {
			return smallstore.View{}, meta.ErrRepoDeleted
		}
		if id != nil {
			v.Hits = append(v.Hits, smallstore.Hit{Key: smallstore.Key{Workspace: *scope == "w:"+ws, Kind: *kind, ID: *id}, Data: data})
		}
	}
	return v, opErr("read small", rows.Err())
}

func (s *Store) SmallRepos(ctx context.Context) ([]string, error) {
	rows, err := s.Pool.Query(ctx, `SELECT substr(scope, 3) FROM small_usage WHERE scope LIKE 'r:%' AND bodies > 0 ORDER BY scope COLLATE "C"`)
	if err != nil {
		return nil, opErr("list small repos", err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	return out, opErr("list small repos", err)
}

func (s *Store) SmallPending(ctx context.Context, repo string, limit int) ([]smallstore.Body, error) {
	rows, err := s.Pool.Query(ctx, `SELECT workspace_id, generation, digest, body FROM small_bodies WHERE repo = $1 ORDER BY created_at, workspace_id COLLATE "C", generation LIMIT $2`, repo, limit)
	if err != nil {
		return nil, opErr("list small bodies", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (smallstore.Body, error) {
		var b smallstore.Body
		return b, r.Scan(&b.Workspace, &b.Generation, &b.Digest, &b.Body)
	})
	if err != nil {
		return nil, opErr("list small bodies", err)
	}
	for i := range out {
		lr, err := s.Pool.Query(ctx, `SELECT scope, kind, object_id, off, len FROM small_locators WHERE workspace_id = $1 AND generation = $2 ORDER BY off, scope COLLATE "C", kind COLLATE "C", object_id COLLATE "C"`, out[i].Workspace, out[i].Generation)
		if err != nil {
			return nil, opErr("list small bodies", err)
		}
		out[i].Items, err = pgx.CollectRows(lr, func(r pgx.CollectableRow) (smallstore.Item, error) {
			var it smallstore.Item
			var scope string
			err := r.Scan(&scope, &it.Kind, &it.ID, &it.Offset, &it.Length)
			it.Workspace = scope == "w:"+out[i].Workspace
			return it, err
		})
		if err != nil {
			return nil, opErr("list small bodies", err)
		}
	}
	return out, nil
}

func (s *Store) SmallRetire(ctx context.Context, repo string, bodies []smallstore.Ref) error {
	var wss []string
	var gens []int64
	for _, b := range bodies {
		wss = append(wss, b.Workspace)
		gens = append(gens, b.Generation)
	}
	return opErr("retire small", s.fenced(ctx, func(tx pgx.Tx) error {
		if len(bodies) == 0 {
			return nil
		}
		var held int64
		err := tx.QueryRow(ctx, `SELECT bodies FROM small_usage WHERE scope = 'r:' || $1 FOR UPDATE`, repo).Scan(&held)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if s.retireHook != nil {
			s.retireHook()
		}
		rows, err := tx.Query(ctx, `
			DELETE FROM small_bodies b USING unnest($2::text[], $3::bigint[]) AS t(w, g)
			WHERE b.repo = $1 AND b.workspace_id = t.w AND b.generation = t.g RETURNING b.workspace_id, b.generation, b.bytes`, repo, wss, gens)
		if err != nil {
			return err
		}
		type gone struct {
			ws    string
			gen   int64
			bytes int64
		}
		removed, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (gone, error) {
			var g gone
			return g, r.Scan(&g.ws, &g.gen, &g.bytes)
		})
		if err != nil || len(removed) == 0 {
			return err
		}
		perWS := map[string][2]int64{}
		var total int64
		var dws []string
		var dgens []int64
		for _, g := range removed {
			u := perWS[g.ws]
			perWS[g.ws] = [2]int64{u[0] + 1, u[1] + g.bytes}
			total += g.bytes
			dws, dgens = append(dws, g.ws), append(dgens, g.gen)
		}
		if _, err := tx.Exec(ctx, `DELETE FROM small_locators l USING unnest($1::text[], $2::bigint[]) AS t(w, g) WHERE l.workspace_id = t.w AND l.generation = t.g`, dws, dgens); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE small_usage SET bodies = bodies - $2, bytes = bytes - $3 WHERE scope = 'r:' || $1`, repo, int64(len(removed)), total); err != nil {
			return err
		}
		order := make([]string, 0, len(perWS))
		for w := range perWS {
			order = append(order, w)
		}
		slices.Sort(order)
		for _, w := range order {
			if _, err := tx.Exec(ctx, `UPDATE small_usage SET bodies = bodies - $2, bytes = bytes - $3 WHERE scope = 'w:' || $1`, w, perWS[w][0], perWS[w][1]); err != nil {
				return err
			}
		}
		return nil
	}, repo))
}

func (s *Store) PruneSmallDecisions(ctx context.Context, before time.Time, limit int) (int, error) {
	tag, err := s.Pool.Exec(ctx, `DELETE FROM write_decisions WHERE (workspace_id, id) IN (SELECT workspace_id, id FROM write_decisions WHERE expires_at <= $1 ORDER BY expires_at LIMIT $2)`, before, limit)
	return int(tag.RowsAffected()), opErr("prune small decisions", err)
}
