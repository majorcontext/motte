package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/layerrow"
)

func (s *HTTPStore) PutLayer(ctx context.Context, key, tree string, files, bytes int64) (layerrow.Row, error) {
	ctx, cl := s.begin(ctx, "vcs.client.layer.put", "/v1/vcs/layers/{key}")
	out, err := s.c().PutLayer(ctx, key, tree, files, bytes)
	return layerrow.Row{Tree: out.Tree, Files: out.Files, Bytes: out.Bytes}, layerErr(cl.end(ctx, 0, err))
}

func (s *HTTPStore) Layer(ctx context.Context, key string) (layerrow.Row, error) {
	ctx, cl := s.begin(ctx, "vcs.client.layer.get", "/v1/vcs/layers/{key}")
	out, err := s.c().Layer(ctx, key)
	return layerrow.Row{Tree: out.Tree, Files: out.Files, Bytes: out.Bytes}, layerErr(cl.end(ctx, 0, err))
}

func layerErr(err error) error {
	if errors.Is(err, client.ErrNotFound) {
		return fmt.Errorf("%w: %w", layerrow.ErrNotFound, err)
	}
	return err
}
