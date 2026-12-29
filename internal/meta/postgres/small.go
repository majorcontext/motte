package postgres

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/meta"
)

var _ smallstore.Store = (*Store)(nil)

func (s *Store) CommitSmall(ctx context.Context, c smallstore.Commit) (smallstore.Receipt, error) {
	if err := c.Validate(); err != nil {
		return smallstore.Receipt{}, err
	}
	if s.fenceHook != nil {
		s.fenceHook()
	}
	pc, err := s.Pool.Acquire(ctx)
	if err != nil {
		return smallstore.Receipt{}, opErr("commit small", err)
	}
	defer pc.Release()
	rec, err := commitSmallOn(ctx, pc, c)
	if err != nil {
		var conflict *meta.OpHeadsConflict
		if errors.As(err, &conflict) {
			return smallstore.Receipt{}, err
		}
		return smallstore.Receipt{}, opErr("commit small", err)
	}
	return rec, nil
}

const (
	smallBegin     = "BEGIN"
	smallCommit    = "COMMIT"
	smallTombstone = `SELECT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = $1)`
	smallWorkspace = `SELECT epoch, placement, repo, deleted_at IS NOT NULL FROM workspaces WHERE id = $1 AND NOT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = $2) FOR UPDATE`
	smallDecision  = `SELECT digest, epoch, generation, heads, expires_at FROM write_decisions WHERE workspace_id = $1 AND id = $2 AND NOT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = $3) AND EXISTS (SELECT 1 FROM workspaces WHERE id = $1 AND repo = $3 AND deleted_at IS NULL) FOR SHARE`
	smallOpHeads   = `SELECT epoch, generation, heads FROM op_heads WHERE workspace_id = $1 AND ` + smallLive + ` FOR UPDATE`
	smallBodyIns   = `INSERT INTO small_bodies (workspace_id, generation, repo, digest, bytes, body, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7)`
	smallLocators  = `
		INSERT INTO small_locators (scope, kind, object_id, workspace_id, generation, off, len)
		SELECT s, k, i, $1, $2, o, l FROM unnest($3::text[], $4::text[], $5::text[], $6::int[], $7::int[]) AS t(s, k, i, o, l)
		ORDER BY s COLLATE "C", k COLLATE "C", i COLLATE "C"
		ON CONFLICT (scope, kind, object_id) DO NOTHING`
	smallHeadsIns = `INSERT INTO op_heads (workspace_id, epoch, generation, heads) VALUES ($1, $2, 1, $3)`
	smallHeadsUpd = `UPDATE op_heads SET epoch = $2, generation = generation + 1, heads = $3, updated_at = now() WHERE workspace_id = $1`
	smallDecIns   = `INSERT INTO write_decisions (workspace_id, id, digest, epoch, generation, heads, created_at, expires_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`
	smallCharge   = `
		WITH r AS (
			INSERT INTO small_usage (scope, bodies, bytes) SELECT $5::text, 1, $7::bigint WHERE $7::bigint <= $9::bigint AND 1 <= $8::bigint AND ` + smallLive + ` AND ` + smallHeadsFit + `
			ON CONFLICT (scope) DO UPDATE SET bodies = small_usage.bodies + 1, bytes = small_usage.bytes + $7
			WHERE small_usage.bodies + 1 <= $8::bigint AND small_usage.bytes + $7::bigint <= $9::bigint RETURNING 1),
		w AS (
			INSERT INTO small_usage (scope, bodies, bytes) SELECT $6::text, 1, $7::bigint WHERE $7::bigint <= $11::bigint AND 1 <= $10::bigint AND EXISTS (SELECT 1 FROM r)
			ON CONFLICT (scope) DO UPDATE SET bodies = small_usage.bodies + 1, bytes = small_usage.bytes + $7
			WHERE small_usage.bodies + 1 <= $10::bigint AND small_usage.bytes + $7::bigint <= $11::bigint RETURNING 1)
		SELECT (SELECT count(*) FROM r), (SELECT count(*) FROM w)`
)

// smallLive holds while the repo has no tombstone, the request has no stored decision and the workspace owns the repo at
// the epoch of the request ($1 workspace, $2 repo, $3 request id, $4 epoch). Each lock after the workspace row waits for
// it, so a commit that cannot write holds no op-heads or usage row that PurgeRepo holds while it waits for the workspace
// row. The decision read locks its row FOR SHARE, so a prune cannot remove the decision between the read and the gates.
const smallLive = `NOT EXISTS (SELECT 1 FROM repo_deletions WHERE repo = $2)
	AND NOT EXISTS (SELECT 1 FROM write_decisions WHERE workspace_id = $1 AND id = $3)
	AND EXISTS (SELECT 1 FROM workspaces WHERE id = $1 AND repo = $2 AND epoch = $4 AND deleted_at IS NULL)`

const smallHeadsFit = `CASE WHEN $12::bigint = 0 THEN NOT EXISTS (SELECT 1 FROM op_heads WHERE workspace_id = $1)
	ELSE EXISTS (SELECT 1 FROM op_heads WHERE workspace_id = $1 AND generation = $12::bigint AND epoch <= $4) END`

// PrepareConn prepares the statements of CommitSmall on a new connection, one exchange each, so that the first commit on
// it also costs two round trips. A server error is ignored (a schema that is not migrated yet): the first batch then
// prepares the statements.
func PrepareConn(ctx context.Context, conn *pgx.Conn) error {
	for _, q := range []string{smallBegin, smallCommit, smallTombstone, smallWorkspace, smallDecision, smallOpHeads, smallBodyIns, smallLocators, smallHeadsIns, smallHeadsUpd, smallDecIns, smallCharge, identityLockSQL(true)} {
		if _, err := conn.Prepare(ctx, q, q); err != nil {
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) {
				return err
			}
		}
	}
	return nil
}

func commitSmallOn(ctx context.Context, pc *pgxpool.Conn, c smallstore.Commit) (smallstore.Receipt, error) {
	conn := pc.Conn()
	open := false
	defer func() {
		if !open {
			return
		}
		if _, err := conn.Exec(context.WithoutCancel(ctx), "ROLLBACK"); err != nil {
			_ = pc.Hijack().Close(context.WithoutCancel(ctx))
		}
	}()
	path, native := repoIdentityPath(c.Repo)
	ep := int64(c.Epoch)
	b := &pgx.Batch{}
	b.Queue(smallBegin)
	if native {
		b.Queue(identityLockSQL(true), path)
	}
	b.Queue(smallTombstone, c.Repo)
	b.Queue(smallWorkspace, c.Workspace, c.Repo)
	b.Queue(smallDecision, c.Workspace, c.ID, c.Repo)
	b.Queue(smallOpHeads, c.Workspace, c.Repo, c.ID, ep)
	b.Queue(smallCharge, c.Workspace, c.Repo, c.ID, ep, "r:"+c.Repo, "w:"+c.Workspace, int64(len(c.Body)),
		c.Limits.RepoBodies, c.Limits.RepoBytes, c.Limits.WorkspaceBodies, c.Limits.WorkspaceBytes, c.Expect)
	br := pc.SendBatch(ctx, b)
	open = true
	read, err := readCommitSmallFence(br, native)
	if cerr := br.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return smallstore.Receipt{}, err
	}
	rec, err := decideCommitSmall(c, read)
	if err != nil || rec.Repeat {
		if _, rerr := conn.Exec(context.WithoutCancel(ctx), "ROLLBACK"); rerr != nil {
			return smallstore.Receipt{}, errors.Join(err, rerr)
		}
		open = false
		return rec, err
	}
	gen := c.Expect + 1
	scopes, kinds, ids, offs, lens := locatorColumns(c)
	w := &pgx.Batch{}
	w.Queue(smallBodyIns, c.Workspace, gen, c.Repo, c.Digest, len(c.Body), c.StoredBody(), c.Now)
	w.Queue(smallLocators, c.Workspace, gen, scopes, kinds, ids, offs, lens)
	if c.Expect == 0 {
		w.Queue(smallHeadsIns, c.Workspace, ep, c.Heads)
	} else {
		w.Queue(smallHeadsUpd, c.Workspace, ep, c.Heads)
	}
	w.Queue(smallDecIns, c.Workspace, c.ID, c.Digest, ep, gen, c.Heads, c.Now, c.Expires)
	w.Queue(smallCommit)
	wr := conn.SendBatch(ctx, w)
	for range w.QueuedQueries {
		if _, err := wr.Exec(); err != nil {
			_ = wr.Close()
			return smallstore.Receipt{}, err
		}
	}
	if err := wr.Close(); err != nil {
		return smallstore.Receipt{}, err
	}
	open = false
	return smallstore.Receipt{ID: c.ID, Digest: c.Digest, Epoch: c.Epoch, Generation: gen, Heads: c.Heads}, nil
}

type smallFence struct {
	repoDeleted bool
	wsFound     bool
	wsEpoch     int64
	wsPlacement int64
	wsRepo      string
	wsDeleted   bool
	prior       decision
	priorFound  bool
	headsFound  bool
	heads       meta.OpHeads
	rFull       bool
	wFull       bool
}

func readCommitSmallFence(br pgx.BatchResults, native bool) (smallFence, error) {
	var f smallFence
	if _, err := br.Exec(); err != nil {
		return f, err
	}
	if native {
		if _, err := br.Exec(); err != nil {
			return f, err
		}
	}
	if err := br.QueryRow().Scan(&f.repoDeleted); err != nil {
		return f, err
	}
	err := br.QueryRow().Scan(&f.wsEpoch, &f.wsPlacement, &f.wsRepo, &f.wsDeleted)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return f, err
	}
	f.wsFound = err == nil
	var depoch int64
	err = br.QueryRow().Scan(&f.prior.Digest, &depoch, &f.prior.Generation, &f.prior.Heads, &f.prior.expires)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return f, err
	}
	f.priorFound = err == nil
	f.prior.Epoch = uint64(depoch)
	var hepoch int64
	err = br.QueryRow().Scan(&hepoch, &f.heads.Generation, &f.heads.Heads)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return f, err
	}
	f.headsFound = err == nil
	f.heads.Epoch = uint64(hepoch)
	var charged [2]int64
	if err := br.QueryRow().Scan(&charged[0], &charged[1]); err != nil {
		return f, err
	}
	f.rFull, f.wFull = charged[0] == 0, charged[1] == 0
	return f, nil
}

func decideCommitSmall(c smallstore.Commit, f smallFence) (smallstore.Receipt, error) {
	switch {
	case f.repoDeleted:
		return smallstore.Receipt{}, meta.ErrRepoDeleted
	case !f.wsFound:
		return smallstore.Receipt{}, meta.ErrClaimLost
	case f.wsDeleted:
		return smallstore.Receipt{}, meta.ErrGone
	case f.wsRepo != c.Repo:
		return smallstore.Receipt{}, meta.ErrWrongRepo
	}
	if f.priorFound {
		prior := f.prior
		prior.ID = c.ID
		switch {
		case prior.Digest != c.Digest || prior.Epoch != c.Epoch:
			return smallstore.Receipt{}, smallstore.ErrRefused
		case !c.Now.Before(prior.expires):
			return smallstore.Receipt{}, smallstore.ErrExpired
		}
		prior.Repeat = true
		return prior.Receipt, nil
	}
	switch {
	case uint64(f.wsEpoch) != c.Epoch, c.Placement != 0 && uint64(f.wsPlacement) != c.Placement:
		return smallstore.Receipt{}, meta.ErrClaimLost
	case !f.headsFound && c.Expect != 0:
		return smallstore.Receipt{}, &meta.OpHeadsConflict{}
	case f.headsFound && (c.Expect == 0 || f.heads.Generation != c.Expect):
		cur := f.heads
		return smallstore.Receipt{}, &meta.OpHeadsConflict{Current: &cur}
	case f.headsFound && f.heads.Epoch > c.Epoch:
		return smallstore.Receipt{}, meta.ErrClaimLost
	case f.rFull, f.wFull:
		return smallstore.Receipt{}, smallstore.ErrFull
	}
	return smallstore.Receipt{}, nil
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
	rows, err := s.Pool.Query(ctx, `SELECT workspace_id, generation, digest, body FROM small_bodies WHERE repo = $1 ORDER BY seq LIMIT $2`, repo, limit)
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
