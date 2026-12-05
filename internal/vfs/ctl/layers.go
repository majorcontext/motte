package ctl

import (
	"context"
	"errors"
	"regexp"

	"github.com/majorcontext/motte/internal/vfs/layers"
)

var layerKeyHex = regexp.MustCompile(`^[0-9a-f]{64}$`)

type layerPackAnswer struct {
	Keys []string `json:"keys"`
}

type layerStateAnswer struct {
	State         string `json:"state"`
	Tree          string `json:"tree"`
	Files         int64  `json:"files"`
	Bytes         int64  `json:"bytes"`
	Error         string `json:"error"`
	Hit           bool   `json:"hit"`
	Base          string `json:"base"`
	HashedFiles   int64  `json:"hashed_files"`
	HashedBytes   int64  `json:"hashed_bytes"`
	UploadedBytes int64  `json:"uploaded_bytes"`
	SkippedBytes  int64  `json:"skipped_bytes"`
}

type layerMountsAnswer struct {
	Layers []layerMountEntry `json:"layers"`
}

type layerMountEntry struct {
	Index int      `json:"index"`
	Key   string   `json:"key"`
	Hit   bool     `json:"hit"`
	Base  string   `json:"base"`
	Roots []string `json:"roots"`
}

func serveLayers(ctx context.Context, l LayerPacker, rq request) any {
	if rq.Op == "layerpack" {
		keys, err := l.PackDeclared(ctx, rq.Index)
		switch {
		case errors.Is(err, layers.ErrInvalid), errors.Is(err, layers.ErrIndex):
			return invalid("layerpack: %v", err)
		case errors.Is(err, layers.ErrBusy):
			return newFailure(CodeBusy, "layerpack: "+err.Error())
		case errors.Is(err, layers.ErrClosed):
			return internal(err)
		case err != nil:
			return storeFail(err)
		}
		return layerPackAnswer{keys}
	}
	if rq.Op == "layermounts" {
		out := layerMountsAnswer{Layers: []layerMountEntry{}}
		for _, m := range l.Mounts() {
			out.Layers = append(out.Layers, layerMountEntry{m.Index, m.Key, m.Hit, m.Base, append([]string{}, m.Roots...)})
		}
		return out
	}
	if !layerKeyHex.MatchString(rq.Key) {
		return invalid("layerstate: key must be 64 lowercase hex digits")
	}
	st := l.State(ctx, rq.Key)
	return layerStateAnswer{st.State, st.Tree, st.Files, st.Bytes, st.Err, st.Hit, st.Base, st.HashedFiles, st.HashedBytes, st.UploadedBytes, st.SkippedBytes}
}
