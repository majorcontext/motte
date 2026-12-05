package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/layerrow"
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
