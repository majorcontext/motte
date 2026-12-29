package store

import (
	"context"
	"errors"
	"fmt"
	"io"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/layerrow"
)

func (s *HTTPStore) PutLayer(ctx context.Context, key, base, tree string, files, bytes int64) (layerrow.Row, error) {
	ctx, cl := s.begin(ctx, "vcs.client.layer.put", "/v1/vcs/layers/{key}")
	out, err := s.c().PutLayerBase(ctx, key, base, tree, files, bytes)
	return layerrow.Row{Key: key, Base: out.Base, Tree: out.Tree, Files: out.Files, Bytes: out.Bytes}, layerErr(cl.end(ctx, 0, err))
}

func (s *HTTPStore) Layer(ctx context.Context, key string) (layerrow.Row, error) {
	ctx, cl := s.begin(ctx, "vcs.client.layer.get", "/v1/vcs/layers/{key}")
	out, err := s.c().Layer(ctx, key)
	return layerrow.Row{Key: key, Base: out.Base, Tree: out.Tree, Files: out.Files, Bytes: out.Bytes}, layerErr(cl.end(ctx, 0, err))
}

// LayersByBase returns the rows with the base key, most recently used first.
func (s *HTTPStore) LayersByBase(ctx context.Context, base string) ([]layerrow.Row, error) {
	ctx, cl := s.begin(ctx, "vcs.client.layer.list", "/v1/vcs/layers")
	out, err := s.c().LayersByBase(ctx, base)
	rows := make([]layerrow.Row, 0, len(out))
	for _, l := range out {
		rows = append(rows, layerrow.Row{Key: l.Key, Base: l.Base, Tree: l.Tree, Files: l.Files, Bytes: l.Bytes})
	}
	return rows, layerErr(cl.end(ctx, 0, err))
}

func layerErr(err error) error {
	if errors.Is(err, client.ErrNotFound) {
		return fmt.Errorf("%w: %w", layerrow.ErrNotFound, err)
	}
	return err
}

func (s *HTTPStore) LayerChunks(ctx context.Context, key string) ([]api.LayerChunk, error) {
	ctx, cl := s.begin(ctx, "vcs.client.layer.chunks", "/v1/vcs/layers/{key}/chunks")
	out, err := s.c().LayerChunks(ctx, key)
	return out, cl.end(ctx, len(out), err)
}

// OpenLayerChunk returns a reader of the stored bytes of a chunk. The span ends when the body starts.
func (s *HTTPStore) OpenLayerChunk(ctx context.Context, name string) (io.ReadCloser, error) {
	ctx, cl := s.begin(ctx, "vcs.client.layer.chunk.get", "/v1/vcs/layer-chunks/{name}")
	s.c()
	_, rc, err := s.download.OpenLayerChunk(ctx, name)
	return rc, cl.end(ctx, 1, err)
}

func (s *HTTPStore) ClaimLayerChunks(ctx context.Context, key string) (string, error) {
	ctx, cl := s.begin(ctx, "vcs.client.layer.chunks.claim", "/v1/vcs/layers/{key}/chunks")
	state, err := s.c().ClaimLayerChunks(ctx, key)
	return state, cl.end(ctx, 0, err)
}

func (s *HTTPStore) PutLayerChunk(ctx context.Context, name string, size int64, r io.ReaderAt) error {
	ctx, cl := s.begin(ctx, "vcs.client.layer.chunk.put", "/v1/vcs/layer-chunks/{name}")
	_, err := s.blobs().PutLayerChunk(ctx, name, size, io.NewSectionReader(r, 0, size))
	return cl.end(ctx, 1, err)
}

func (s *HTTPStore) PutLayerChunks(ctx context.Context, key, tree string, names []string) error {
	ctx, cl := s.begin(ctx, "vcs.client.layer.chunks.put", "/v1/vcs/layers/{key}/chunks")
	_, err := s.c().PutLayerChunks(ctx, key, tree, names)
	return cl.end(ctx, len(names), err)
}
