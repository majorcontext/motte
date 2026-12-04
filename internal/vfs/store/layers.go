package store

import (
	"context"

	"github.com/majorcontext/motte/api"
)

func (s *HTTPStore) PutLayer(ctx context.Context, key, tree string, files, bytes int64) (api.Layer, error) {
	ctx, cl := s.begin(ctx, "vcs.client.layer.put", "/v1/vcs/layers/{key}")
	out, err := s.c().PutLayer(ctx, key, tree, files, bytes)
	return out, cl.end(ctx, 0, err)
}

func (s *HTTPStore) Layer(ctx context.Context, key string) (api.Layer, error) {
	ctx, cl := s.begin(ctx, "vcs.client.layer.get", "/v1/vcs/layers/{key}")
	out, err := s.c().Layer(ctx, key)
	return out, cl.end(ctx, 0, err)
}
