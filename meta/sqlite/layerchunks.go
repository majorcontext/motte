package sqlite

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func scanChunk(row interface{ Scan(...any) error }) (c meta.LayerChunk, err error) {
	err = row.Scan(&c.Name, &c.Object, &c.Digest, &c.Stored, &c.Plain, &c.Blobs)
	return c, err
}

// chunkLost names the reason of a write of ws that changed nothing: a deleted repo, a lost fence, or else other.
func (s *Store) chunkLost(ctx context.Context, ws string, epoch uint64, repo string, other error) error {
	return s.lostOr(ctx, repo, func() error {
		if err := sqlcore.FenceLost(ctx, s.probe(), ws, epoch, s.at.Placement, repo); err != nil {
			return err
		}
		return other
	})
}

func (s *Store) ClaimLayerChunks(ctx context.Context, ws string, epoch uint64, repo, key string, hold time.Duration) (meta.ChunkClaim, error) {
	now := micros()
	res, err := s.db.ExecContext(ctx, sqlcore.ClaimLayerChunks, ws, int64(epoch), repo, key, now, now+hold.Microseconds(), int64(s.at.Placement))
	if err != nil {
		return 0, fmt.Errorf("sqlite: claim layer chunks: %w", err)
	}
	if n, _ := res.RowsAffected(); n > 0 {
		return meta.ChunksYours, nil
	}
	if err := s.chunkLost(ctx, ws, epoch, repo, nil); err != nil {
		return 0, err
	}
	var chunked bool
	err = s.db.QueryRowContext(ctx, sqlcore.LayerChunked, repo, key).Scan(&chunked)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return 0, meta.ErrNotFound
	case err != nil:
		return 0, fmt.Errorf("sqlite: claim layer chunks: %w", err)
	case chunked:
		return meta.ChunksStored, nil
	}
	return meta.ChunksBusy, nil
}

func (s *Store) PutLayerChunk(ctx context.Context, ws string, epoch uint64, repo string, c meta.LayerChunk) (meta.LayerChunk, error) {
	var out meta.LayerChunk
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		var err error
		out, err = scanChunk(tx.QueryRowContext(ctx, sqlcore.PutLayerChunk, ws, int64(epoch), repo, c.Name, c.Object, c.Digest, c.Stored, c.Plain, c.Blobs, micros(), int64(s.at.Placement)))
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, sqlcore.KeepLayerChunk, repo, c.Name)
		return err
	})
	if errors.Is(err, sql.ErrNoRows) {
		return meta.LayerChunk{}, s.chunkLost(ctx, ws, epoch, repo, meta.ErrChunkGone)
	}
	if err != nil {
		return meta.LayerChunk{}, fmt.Errorf("sqlite: put layer chunk: %w", err)
	}
	return out, nil
}

func (s *Store) RenewLayerChunk(ctx context.Context, ws string, epoch uint64, repo, name string) (meta.LayerChunk, error) {
	c, err := scanChunk(s.db.QueryRowContext(ctx, sqlcore.RenewLayerChunk, ws, int64(epoch), repo, name, micros(), int64(s.at.Placement)))
	if errors.Is(err, sql.ErrNoRows) {
		return meta.LayerChunk{}, s.chunkLost(ctx, ws, epoch, repo, meta.ErrNotFound)
	}
	if err != nil {
		return meta.LayerChunk{}, fmt.Errorf("sqlite: renew layer chunk: %w", err)
	}
	return c, nil
}

func (s *Store) LayerChunk(ctx context.Context, repo, name string) (meta.LayerChunk, error) {
	c, err := scanChunk(s.db.QueryRowContext(ctx, sqlcore.ReadLayerChunk, repo, name))
	if errors.Is(err, sql.ErrNoRows) {
		return meta.LayerChunk{}, meta.ErrNotFound
	}
	if err != nil {
		return meta.LayerChunk{}, fmt.Errorf("sqlite: read layer chunk: %w", err)
	}
	return c, nil
}

func (s *Store) PutLayerChunkList(ctx context.Context, ws string, epoch uint64, repo, key, tree string, names []string) ([]meta.LayerChunk, error) {
	list, err := json.Marshal(names)
	if err != nil {
		return nil, err
	}
	var changed int64
	err = inTx(ctx, s.db, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, sqlcore.ListLayerChunks, ws, int64(epoch), repo, key, string(list), int64(s.at.Placement), tree)
		if err != nil {
			return err
		}
		changed, _ = res.RowsAffected()
		_, err = tx.ExecContext(ctx, sqlcore.FillLayerChunks, repo, key, string(list))
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("sqlite: put layer chunk list: %w", err)
	}
	if changed == 0 {
		if err := s.chunkLost(ctx, ws, epoch, repo, nil); err != nil {
			return nil, err
		}
		if l, err := s.Layer(ctx, repo, key); err != nil || tree != "" && l.Tree != tree {
			return nil, cmp.Or(err, meta.ErrNotFound)
		}
	}
	out, err := s.LayerChunkList(ctx, repo, key)
	if !errors.Is(err, meta.ErrNotFound) {
		return out, err
	}
	if _, err := s.Layer(ctx, repo, key); err != nil {
		return nil, err
	}
	return nil, meta.ErrChunkGone
}

func (s *Store) LayerChunkList(ctx context.Context, repo, key string) ([]meta.LayerChunk, error) {
	rows, err := s.db.QueryContext(ctx, sqlcore.LayerChunkList, repo, key)
	if err != nil {
		return nil, fmt.Errorf("sqlite: read layer chunk list: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []meta.LayerChunk
	for rows.Next() {
		c, err := scanChunk(rows)
		if err != nil {
			return nil, fmt.Errorf("sqlite: read layer chunk list: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sqlite: read layer chunk list: %w", err)
	}
	if len(out) == 0 {
		return nil, meta.ErrNotFound
	}
	return out, nil
}

func (s *Store) DropLayerChunks(ctx context.Context, repo string, before, at time.Time, limit int) (int, error) {
	var n int64
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, sqlcore.RetireLayerChunks, repo, before.UnixMicro(), limit, at.UnixMicro()); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, sqlcore.DropLayerChunks, repo, before.UnixMicro(), limit)
		if err != nil {
			return err
		}
		n, _ = res.RowsAffected()
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("sqlite: drop layer chunks: %w", err)
	}
	if n == 0 {
		return 0, s.lostOr(ctx, repo, func() error { return nil })
	}
	return int(n), nil
}
