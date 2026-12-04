package ctl

import (
	"context"
	"errors"
	"regexp"

	"github.com/majorcontext/motte/internal/vfs/layers"
)

var layerKeyHex = regexp.MustCompile(`^[0-9a-f]{64}$`)

type layerPackAnswer struct {
	Key string `json:"key"`
}

type layerStateAnswer struct {
	State string `json:"state"`
	Tree  string `json:"tree"`
	Files int64  `json:"files"`
	Bytes int64  `json:"bytes"`
	Error string `json:"error"`
}

func serveLayers(ctx context.Context, l LayerPacker, rq request) any {
	if rq.Op == "layerpack" {
		if rq.Layer == nil {
			return invalid("layerpack: a layer declaration is required")
		}
		key, err := l.Pack(ctx, *rq.Layer)
		if errors.Is(err, layers.ErrInvalid) {
			return invalid("layerpack: %v", err)
		}
		switch {
		case errors.Is(err, layers.ErrBusy):
			return newFailure(CodeBusy, "layerpack: "+err.Error())
		case errors.Is(err, layers.ErrClosed):
			return internal(err)
		case err != nil:
			return storeFail(err)
		}
		return layerPackAnswer{key}
	}
	if !layerKeyHex.MatchString(rq.Key) {
		return invalid("layerstate: key must be 64 lowercase hex digits")
	}
	st := l.State(ctx, rq.Key)
	return layerStateAnswer{st.State, st.Tree, st.Files, st.Bytes, st.Err}
}
