package d1

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) OpHeads(ctx context.Context, ws string) (meta.OpHeads, error) {
	var h meta.OpHeads
	var epoch int64
	var heads string
	err := s.readOne(ctx, "read op heads", []any{&epoch, &h.Generation, &heads}, `SELECT epoch, generation, heads FROM op_heads WHERE workspace_id = ?`, ws)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.OpHeads{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.OpHeads{}, err
	}
	if err := json.Unmarshal([]byte(heads), &h.Heads); err != nil {
		return meta.OpHeads{}, fmt.Errorf("d1: read op heads: %w", err)
	}
	h.Epoch = uint64(epoch)
	return h, nil
}

func (s *Store) SwapOpHeads(ctx context.Context, ws string, epoch uint64, repo string, expect int64, heads []string) (meta.OpHeads, error) {
	raw, err := json.Marshal(heads)
	if err != nil {
		return meta.OpHeads{}, fmt.Errorf("d1: swap op heads: %w", err)
	}
	stmt := Q(`
		UPDATE op_heads SET epoch = ?2, generation = generation + 1, heads = ?5, updated_at = ?6
		WHERE workspace_id = ?1 AND generation = ?4 AND epoch <= ?2 AND `+sqlcore.FenceHolds("?7")+`
		RETURNING generation`, ws, epoch, repo, expect, string(raw), micros(), int64(s.at.Placement))
	if expect == 0 {
		stmt = Q(`
			INSERT INTO op_heads (workspace_id, epoch, generation, heads, updated_at)
			SELECT ?1, ?2, 1, ?4, ?5 WHERE `+sqlcore.FenceHolds("?6")+`
			ON CONFLICT (workspace_id) DO NOTHING
			RETURNING generation`, ws, epoch, repo, string(raw), micros(), int64(s.at.Placement))
	}
	res, err := s.write(ctx, "swap op heads", stmt)
	if err != nil {
		return meta.OpHeads{}, err
	}
	var generation int64
	if err := scanFirst(res[0].Rows, "swap op heads", []any{&generation}); err == nil {
		return meta.OpHeads{Epoch: epoch, Generation: generation, Heads: heads}, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return meta.OpHeads{}, err
	}
	return meta.OpHeads{}, s.lostOr(ctx, repo, func() error { return sqlcore.OpHeadsLost(ctx, s.probe(), ws, epoch, s.at.Placement, repo) })
}

func (s *Store) RetireFiles(ctx context.Context, repo string, keys []string, at time.Time) error {
	var stmts []Stmt
	for _, list := range keyLists(keys) {
		stmts = append(stmts, Q(`INSERT INTO pack_retired (repo, key, retired_at) SELECT ?1, value, ?3 FROM json_each(?2) WHERE `+sqlcore.NotDeleted("?1")+`
			ON CONFLICT (repo, key) DO UPDATE SET retired_at = excluded.retired_at WHERE deleting_at IS NULL`, repo, list, at.UnixMicro()))
	}
	if len(stmts) == 0 {
		return nil
	}
	res, err := s.write(ctx, "retire files", append(stmts, Q(`SELECT NOT `+sqlcore.NotDeleted("?1"), repo))...)
	if err != nil {
		return err
	}
	var deleted bool
	if err := scanFirst(res[len(res)-1].Rows, "retire files", []any{&deleted}); err != nil {
		return err
	}
	if deleted {
		return meta.ErrRepoDeleted
	}
	return nil
}

// keyLists encodes keys as JSON arrays, each well under the 2,000,000 bytes of a D1 bound value. A statement takes one
// array and reads it with json_each, so a call is a few statements and never one for each key. The contract acts on
// each key alone, so a long list may be several statements of one batch.
func keyLists(keys []string) []string {
	var out []string
	for len(keys) > 0 {
		n, size := 0, 2
		for n < len(keys) && size+len(keys[n])*6+3 <= maxKeyList {
			size += len(keys[n])*6 + 3
			n++
		}
		n = max(n, 1)
		raw, _ := json.Marshal(keys[:n])
		out = append(out, string(raw))
		keys = keys[n:]
	}
	return out
}

// maxKeyList bounds the size of one JSON list of keys. A key takes at most six bytes for each byte when escaped.
const maxKeyList = 1_000_000

// writeAll runs stmts as one batch, and nothing for no statement.
func (s *Store) writeAll(ctx context.Context, op string, stmts []Stmt) error {
	if len(stmts) == 0 {
		return nil
	}
	_, err := s.write(ctx, op, stmts...)
	return err
}

func (s *Store) RetiredFiles(ctx context.Context, repo string, retiredBefore, staleBefore time.Time, limit int) ([]meta.Retired, error) {
	rows, err := s.read(ctx, "list retired files", `SELECT key, retired_at, deleting_at FROM pack_retired WHERE repo = ? AND retired_at <= ? AND (deleting_at IS NULL OR deleting_at <= ?) ORDER BY retired_at, key LIMIT ?`, repo, retiredBefore.UnixMicro(), staleBefore.UnixMicro(), limit)
	if err != nil {
		return nil, err
	}
	var out []meta.Retired
	for _, row := range rows {
		var r meta.Retired
		var at int64
		var del sql.NullInt64
		if err := row.Scan(&r.Key, &at, &del); err != nil {
			return nil, fmt.Errorf("d1: list retired files: %w", err)
		}
		r.At = time.UnixMicro(at).UTC()
		if del.Valid {
			r.Deleting, r.DeletingAt = true, time.UnixMicro(del.Int64).UTC()
		}
		out = append(out, r)
	}
	return out, nil
}

func (s *Store) BeginDelete(ctx context.Context, repo string, keys []string, now, staleBefore, retiredBefore time.Time) ([]string, error) {
	var stmts []Stmt
	for _, list := range keyLists(keys) {
		stmts = append(stmts, Q(`UPDATE pack_retired SET deleting_at = ?1 WHERE repo = ?2 AND key IN (SELECT value FROM json_each(?3))
			AND retired_at <= ?4 AND (deleting_at IS NULL OR deleting_at <= ?5) AND `+sqlcore.NotDeleted("?2")+` RETURNING key`,
			now.UnixMicro(), repo, list, retiredBefore.UnixMicro(), staleBefore.UnixMicro()))
	}
	if len(stmts) == 0 {
		return nil, nil
	}
	res, err := s.write(ctx, "begin delete", append(stmts, Q(`SELECT NOT `+sqlcore.NotDeleted("?1"), repo))...)
	if err != nil {
		return nil, err
	}
	var deleted bool
	if err := scanFirst(res[len(res)-1].Rows, "begin delete", []any{&deleted}); err != nil {
		return nil, err
	}
	if deleted {
		return nil, meta.ErrRepoDeleted
	}
	var out []string
	for _, r := range res[:len(res)-1] {
		for _, row := range r.Rows {
			var k string
			if err := row.Scan(&k); err != nil {
				return nil, fmt.Errorf("d1: begin delete: %w", err)
			}
			out = append(out, k)
		}
	}
	return out, nil
}

func (s *Store) ForgetRetired(ctx context.Context, repo string, keys []string) error {
	var stmts []Stmt
	for _, list := range keyLists(keys) {
		stmts = append(stmts, Q(`DELETE FROM pack_retired WHERE repo = ?1 AND key IN (SELECT value FROM json_each(?2))`, repo, list))
	}
	return s.writeAll(ctx, "forget retired files", stmts)
}

// ManifestRepos lists in pages by repo.
func (s *Store) ManifestRepos(ctx context.Context) ([]string, error) {
	var out []string
	after, n := "", s.page(5000)
	for {
		rows, err := s.read(ctx, "list manifest repos", `SELECT repo FROM pack_manifests WHERE repo > ? AND `+sqlcore.NotDeleted("pack_manifests.repo")+` ORDER BY repo LIMIT ?`, after, n)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			if err := row.Scan(&after); err != nil {
				return nil, fmt.Errorf("d1: list manifest repos: %w", err)
			}
			out = append(out, after)
		}
		if len(rows) < n {
			return out, nil
		}
	}
}

func (s *Store) PutLayer(ctx context.Context, ws string, epoch uint64, repo string, l meta.Layer) (meta.Layer, error) {
	res, err := s.write(ctx, "put layer", Q(`
		INSERT INTO layers (repo, key, tree, files, bytes, created_at, last_used_at, base_key)
		SELECT ?3, ?4, ?5, ?6, ?7, ?8, ?8, ?9 WHERE `+sqlcore.FenceHolds("?10")+`
		ON CONFLICT (repo, key) DO UPDATE SET key = layers.key
		RETURNING tree, files, bytes, created_at, last_used_at, base_key`, ws, epoch, repo, l.Key, l.Tree, l.Files, l.Bytes, micros(), l.BaseKey, int64(s.at.Placement)))
	if err != nil {
		return meta.Layer{}, err
	}
	out := meta.Layer{Key: l.Key}
	var created, used int64
	err = scanFirst(res[0].Rows, "put layer", []any{&out.Tree, &out.Files, &out.Bytes, &created, &used, &out.BaseKey})
	if errors.Is(err, sql.ErrNoRows) {
		if err := s.lostOr(ctx, repo, func() error { return sqlcore.FenceLost(ctx, s.probe(), ws, epoch, s.at.Placement, repo) }); err != nil {
			return meta.Layer{}, err
		}
		return meta.Layer{}, meta.ErrClaimLost
	}
	if err != nil {
		return meta.Layer{}, err
	}
	out.CreatedAt, out.LastUsedAt = time.UnixMicro(created).UTC(), time.UnixMicro(used).UTC()
	return out, nil
}

func (s *Store) Layer(ctx context.Context, repo, key string) (meta.Layer, error) {
	l := meta.Layer{Key: key}
	var created, used int64
	err := s.readOne(ctx, "read layer", []any{&l.Tree, &l.Files, &l.Bytes, &created, &used, &l.BaseKey}, `SELECT tree, files, bytes, created_at, last_used_at, base_key FROM layers WHERE repo = ? AND key = ?`, repo, key)
	if errors.Is(err, sql.ErrNoRows) {
		return meta.Layer{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.Layer{}, err
	}
	l.CreatedAt, l.LastUsedAt = time.UnixMicro(created).UTC(), time.UnixMicro(used).UTC()
	return l, nil
}

func (s *Store) Layers(ctx context.Context, repo string) ([]meta.Layer, error) {
	rows, err := s.read(ctx, "list layers", `SELECT key, tree, files, bytes, created_at, last_used_at, base_key FROM layers WHERE repo = ? ORDER BY last_used_at DESC, key`, repo)
	if err != nil {
		return nil, err
	}
	var out []meta.Layer
	for _, row := range rows {
		var l meta.Layer
		var created, used int64
		if err := row.Scan(&l.Key, &l.Tree, &l.Files, &l.Bytes, &created, &used, &l.BaseKey); err != nil {
			return nil, fmt.Errorf("d1: list layers: %w", err)
		}
		l.CreatedAt, l.LastUsedAt = time.UnixMicro(created).UTC(), time.UnixMicro(used).UTC()
		out = append(out, l)
	}
	return out, nil
}

func (s *Store) LayersByBase(ctx context.Context, repo, baseKey string, limit int) ([]meta.Layer, error) {
	if baseKey == "" {
		return nil, nil
	}
	rows, err := s.read(ctx, "list layers by base", `SELECT key, tree, files, bytes, created_at, last_used_at, base_key FROM layers WHERE repo = ? AND base_key = ? ORDER BY last_used_at DESC, key LIMIT ?`, repo, baseKey, limit)
	if err != nil {
		return nil, err
	}
	var out []meta.Layer
	for _, row := range rows {
		var l meta.Layer
		var created, used int64
		if err := row.Scan(&l.Key, &l.Tree, &l.Files, &l.Bytes, &created, &used, &l.BaseKey); err != nil {
			return nil, fmt.Errorf("d1: list layers by base: %w", err)
		}
		l.CreatedAt, l.LastUsedAt = time.UnixMicro(created).UTC(), time.UnixMicro(used).UTC()
		out = append(out, l)
	}
	return out, nil
}

func (s *Store) TouchLayer(ctx context.Context, repo, key string, at time.Time) error {
	res, err := s.write(ctx, "touch layer", Q(`UPDATE layers SET last_used_at = ?3 WHERE repo = ?1 AND key = ?2 AND last_used_at < ?3 AND `+sqlcore.NotDeleted("?1"), repo, key, at.UnixMicro()))
	if err != nil {
		return err
	}
	if res[0].Changes == 0 {
		return s.repoDeleted(ctx, repo)
	}
	return nil
}

func (s *Store) DeleteLayerIfUnused(ctx context.Context, repo, key string, lastUsed time.Time) error {
	_, err := s.write(ctx, "delete unused layer", Q(`DELETE FROM layers WHERE repo = ?1 AND key = ?2 AND last_used_at <= ?3`, repo, key, lastUsed.UnixMicro()))
	return err
}

func (s *Store) DeleteLayer(ctx context.Context, repo, key string) error {
	_, err := s.write(ctx, "delete layer", Q(`DELETE FROM layers WHERE repo = ?1 AND key = ?2`, repo, key))
	return err
}
