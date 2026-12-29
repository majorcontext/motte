package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

const chunkColumns = `name, object, digest, stored, plain, blobs`

func scanChunk(r pgx.CollectableRow) (c meta.LayerChunk, err error) {
	err = r.Scan(&c.Name, &c.Object, &c.Digest, &c.Stored, &c.Plain, &c.Blobs)
	return c, err
}

func missingKey(err error) bool {
	var pe *pgconn.PgError
	return errors.As(err, &pe) && pe.Code == "23503"
}

// claimed runs fn in a transaction that holds the fence of ws.
func (s *Store) claimed(ctx context.Context, op, ws string, epoch uint64, repo string, fn func(tx pgx.Tx) error) error {
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		var id string
		err := tx.QueryRow(ctx, guard(4), ws, int64(epoch), repo, int64(s.at.Placement)).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return meta.ErrClaimLost
		}
		if err != nil {
			return err
		}
		return fn(tx)
	}, repo)
	switch {
	case errors.Is(err, meta.ErrClaimLost):
		if lost := sqlcore.FenceLost(ctx, s.probe(), ws, epoch, s.at.Placement, repo); lost != nil {
			return lost
		}
		return meta.ErrClaimLost
	case errors.Is(err, meta.ErrNotFound), errors.Is(err, meta.ErrChunkGone):
		return err
	}
	return opErr(op, err)
}

func (s *Store) ClaimLayerChunks(ctx context.Context, ws string, epoch uint64, repo, key string, hold time.Duration) (meta.ChunkClaim, error) {
	var out meta.ChunkClaim
	err := s.claimed(ctx, "claim layer chunks", ws, epoch, repo, func(tx pgx.Tx) error {
		var chunked, free bool
		err := tx.QueryRow(ctx, `SELECT chunked, chunk_holder = $3 OR COALESCE(chunk_until <= clock_timestamp(), true) FROM layers WHERE repo = $1 AND key = $2 FOR UPDATE`, repo, key, ws).Scan(&chunked, &free)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return meta.ErrNotFound
		case err != nil:
			return err
		case chunked:
			out = meta.ChunksStored
			return nil
		case !free:
			out = meta.ChunksBusy
			return nil
		}
		out = meta.ChunksYours
		_, err = tx.Exec(ctx, `UPDATE layers SET chunk_holder = $3, chunk_until = clock_timestamp() + $4 WHERE repo = $1 AND key = $2`, repo, key, ws, hold)
		return err
	})
	return out, err
}

func (s *Store) PutLayerChunk(ctx context.Context, ws string, epoch uint64, repo string, c meta.LayerChunk) (meta.LayerChunk, error) {
	var out meta.LayerChunk
	err := s.claimed(ctx, "put layer chunk", ws, epoch, repo, func(tx pgx.Tx) error {
		var mine bool
		err := tx.QueryRow(ctx, `SELECT deleting_at IS NULL FROM pack_retired WHERE repo = $1 AND key = $2 FOR UPDATE`, repo, c.Object).Scan(&mine)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if !mine {
			if out, err = renewChunk(ctx, tx, repo, c.Name); errors.Is(err, meta.ErrNotFound) {
				return meta.ErrChunkGone
			}
			return err
		}
		rows, err := tx.Query(ctx, `INSERT INTO layer_chunks (repo, `+chunkColumns+`) VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (repo, name) DO UPDATE SET named_at = now() RETURNING `+chunkColumns, repo, c.Name, c.Object, c.Digest, c.Stored, c.Plain, c.Blobs)
		if err != nil {
			return err
		}
		if out, err = pgx.CollectExactlyOneRow(rows, scanChunk); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `DELETE FROM pack_retired WHERE repo = $1 AND key = $2`, repo, out.Object)
		return err
	})
	if err != nil {
		return meta.LayerChunk{}, err
	}
	return out, nil
}

func (s *Store) RenewLayerChunk(ctx context.Context, ws string, epoch uint64, repo, name string) (meta.LayerChunk, error) {
	var out meta.LayerChunk
	err := s.claimed(ctx, "renew layer chunk", ws, epoch, repo, func(tx pgx.Tx) (err error) {
		out, err = renewChunk(ctx, tx, repo, name)
		return err
	})
	if err != nil {
		return meta.LayerChunk{}, err
	}
	return out, nil
}

func renewChunk(ctx context.Context, tx pgx.Tx, repo, name string) (meta.LayerChunk, error) {
	rows, err := tx.Query(ctx, `UPDATE layer_chunks SET named_at = now() WHERE repo = $1 AND name = $2 RETURNING `+chunkColumns, repo, name)
	if err != nil {
		return meta.LayerChunk{}, err
	}
	c, err := pgx.CollectExactlyOneRow(rows, scanChunk)
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.LayerChunk{}, meta.ErrNotFound
	}
	return c, err
}

func (s *Store) LayerChunk(ctx context.Context, repo, name string) (meta.LayerChunk, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+chunkColumns+` FROM layer_chunks WHERE repo = $1 AND name = $2`, repo, name)
	if err != nil {
		return meta.LayerChunk{}, fmt.Errorf("postgres: read layer chunk: %w", err)
	}
	c, err := pgx.CollectExactlyOneRow(rows, scanChunk)
	if errors.Is(err, pgx.ErrNoRows) {
		return meta.LayerChunk{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.LayerChunk{}, fmt.Errorf("postgres: read layer chunk: %w", err)
	}
	return c, nil
}

func (s *Store) PutLayerChunkList(ctx context.Context, ws string, epoch uint64, repo, key, tree string, names []string) ([]meta.LayerChunk, error) {
	err := s.claimed(ctx, "put layer chunk list", ws, epoch, repo, func(tx pgx.Tx) error {
		var chunked bool
		err := tx.QueryRow(ctx, `SELECT chunked FROM layers WHERE repo = $1 AND key = $2 AND ($3 = '' OR tree = $3) FOR UPDATE`, repo, key, tree).Scan(&chunked)
		if errors.Is(err, pgx.ErrNoRows) {
			return meta.ErrNotFound
		}
		if err != nil || chunked {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO layer_chunk_lists (repo, key, place, name) SELECT $1, $2, n.place - 1, n.name FROM unnest($3::text[]) WITH ORDINALITY AS n(name, place)`, repo, key, names)
		if missingKey(err) {
			return meta.ErrChunkGone
		}
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE layers SET chunked = true, chunk_holder = '', chunk_until = NULL WHERE repo = $1 AND key = $2`, repo, key)
		return err
	})
	if err != nil {
		return nil, err
	}
	return s.LayerChunkList(ctx, repo, key)
}

func (s *Store) LayerChunkList(ctx context.Context, repo, key string) ([]meta.LayerChunk, error) {
	rows, err := s.Pool.Query(ctx, `SELECT c.name, c.object, c.digest, c.stored, c.plain, c.blobs FROM layer_chunk_lists l
		JOIN layer_chunks c ON c.repo = l.repo AND c.name = l.name WHERE l.repo = $1 AND l.key = $2 ORDER BY l.place`, repo, key)
	if err != nil {
		return nil, fmt.Errorf("postgres: read layer chunk list: %w", err)
	}
	out, err := pgx.CollectRows(rows, scanChunk)
	if err != nil {
		return nil, fmt.Errorf("postgres: read layer chunk list: %w", err)
	}
	if len(out) == 0 {
		return nil, meta.ErrNotFound
	}
	return out, nil
}

// DropLayerChunks can pick a chunk that a list names before this statement deletes it. The foreign key then refuses the
// whole statement, and a later call picks again.
func (s *Store) DropLayerChunks(ctx context.Context, repo string, before, at time.Time, limit int) (int, error) {
	var n int
	err := s.fenced(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `
			WITH picked AS (
				SELECT name FROM layer_chunks c WHERE repo = $1 AND named_at <= $2
					AND NOT EXISTS (SELECT 1 FROM layer_chunk_lists l WHERE l.repo = c.repo AND l.name = c.name)
				ORDER BY name COLLATE "C" LIMIT $4 FOR UPDATE SKIP LOCKED
			), gone AS (
				DELETE FROM layer_chunks WHERE repo = $1 AND name IN (SELECT name FROM picked) RETURNING object
			), retired AS (
				INSERT INTO pack_retired (repo, key, retired_at) SELECT $1, object, $3 FROM gone ORDER BY object COLLATE "C"
				ON CONFLICT (repo, key) DO UPDATE SET retired_at = EXCLUDED.retired_at WHERE pack_retired.deleting_at IS NULL
			) SELECT count(*) FROM gone`, repo, before, at, limit).Scan(&n)
	}, repo)
	if missingKey(err) {
		return 0, nil
	}
	return n, opErr("drop layer chunks", err)
}
