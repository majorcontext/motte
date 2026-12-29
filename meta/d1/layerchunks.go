package d1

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

func chunksOf(op string, rows []Row) ([]meta.LayerChunk, error) {
	var out []meta.LayerChunk
	for _, row := range rows {
		var c meta.LayerChunk
		if err := row.Scan(&c.Name, &c.Object, &c.Digest, &c.Stored, &c.Plain, &c.Blobs); err != nil {
			return nil, fmt.Errorf("d1: %s: %w", op, err)
		}
		out = append(out, c)
	}
	return out, nil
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
	const op = "claim layer chunks"
	now := micros()
	res, err := s.write(ctx, op, Q(sqlcore.ClaimLayerChunks, ws, epoch, repo, key, now, now+hold.Microseconds(), int64(s.at.Placement)))
	if err != nil {
		return 0, err
	}
	if res[0].Changes > 0 {
		return meta.ChunksYours, nil
	}
	if err := s.chunkLost(ctx, ws, epoch, repo, nil); err != nil {
		return 0, err
	}
	var chunked bool
	err = s.readOne(ctx, op, []any{&chunked}, sqlcore.LayerChunked, repo, key)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return 0, meta.ErrNotFound
	case err != nil:
		return 0, err
	case chunked:
		return meta.ChunksStored, nil
	}
	return meta.ChunksBusy, nil
}

func (s *Store) PutLayerChunk(ctx context.Context, ws string, epoch uint64, repo string, c meta.LayerChunk) (meta.LayerChunk, error) {
	const op = "put layer chunk"
	res, err := s.write(ctx, op,
		Q(sqlcore.PutLayerChunk, ws, epoch, repo, c.Name, c.Object, c.Digest, c.Stored, c.Plain, c.Blobs, micros(), int64(s.at.Placement)),
		Q(sqlcore.KeepLayerChunk, repo, c.Name))
	if err != nil {
		return meta.LayerChunk{}, err
	}
	return s.oneChunk(ctx, op, res[0].Rows, ws, epoch, repo, meta.ErrChunkGone)
}

func (s *Store) RenewLayerChunk(ctx context.Context, ws string, epoch uint64, repo, name string) (meta.LayerChunk, error) {
	const op = "renew layer chunk"
	res, err := s.write(ctx, op, Q(sqlcore.RenewLayerChunk, ws, epoch, repo, name, micros(), int64(s.at.Placement)))
	if err != nil {
		return meta.LayerChunk{}, err
	}
	return s.oneChunk(ctx, op, res[0].Rows, ws, epoch, repo, meta.ErrNotFound)
}

func (s *Store) oneChunk(ctx context.Context, op string, rows []Row, ws string, epoch uint64, repo string, none error) (meta.LayerChunk, error) {
	cs, err := chunksOf(op, rows)
	if err != nil {
		return meta.LayerChunk{}, err
	}
	if len(cs) == 0 {
		return meta.LayerChunk{}, s.chunkLost(ctx, ws, epoch, repo, none)
	}
	return cs[0], nil
}

func (s *Store) LayerChunk(ctx context.Context, repo, name string) (meta.LayerChunk, error) {
	const op = "read layer chunk"
	rows, err := s.read(ctx, op, sqlcore.ReadLayerChunk, repo, name)
	if err != nil {
		return meta.LayerChunk{}, err
	}
	cs, err := chunksOf(op, rows)
	if err != nil {
		return meta.LayerChunk{}, err
	}
	if len(cs) == 0 {
		return meta.LayerChunk{}, meta.ErrNotFound
	}
	return cs[0], nil
}

func (s *Store) PutLayerChunkList(ctx context.Context, ws string, epoch uint64, repo, key, tree string, names []string) ([]meta.LayerChunk, error) {
	list, err := json.Marshal(names)
	if err != nil {
		return nil, err
	}
	res, err := s.write(ctx, "put layer chunk list",
		Q(sqlcore.ListLayerChunks, ws, epoch, repo, key, string(list), int64(s.at.Placement), tree),
		Q(sqlcore.FillLayerChunks, repo, key, string(list)))
	if err != nil {
		return nil, err
	}
	if res[0].Changes == 0 {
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
	const op = "read layer chunk list"
	rows, err := s.read(ctx, op, sqlcore.LayerChunkList, repo, key)
	if err != nil {
		return nil, err
	}
	out, err := chunksOf(op, rows)
	if err == nil && len(out) == 0 {
		return nil, meta.ErrNotFound
	}
	return out, err
}

func (s *Store) DropLayerChunks(ctx context.Context, repo string, before, at time.Time, limit int) (int, error) {
	res, err := s.write(ctx, "drop layer chunks",
		Q(sqlcore.RetireLayerChunks, repo, before.UnixMicro(), limit, at.UnixMicro()),
		Q(sqlcore.DropLayerChunks, repo, before.UnixMicro(), limit))
	if err != nil {
		return 0, err
	}
	if n := res[1].Changes; n > 0 {
		return int(n), nil
	}
	return 0, s.lostOr(ctx, repo, func() error { return nil })
}
