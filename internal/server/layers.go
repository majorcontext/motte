package server

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const (
	maxLayerEntries = 4 << 20
	layerTouchEvery = time.Hour
)

var errLayerTimeout = errors.New("server: layer check passed its time limit")

var errLayerQuota = errors.New("server: layer is over the quota of the repository")

var errLayerIncomplete = errors.New("server: layer tree names a missing object")

func incomplete(err error) error {
	if errors.Is(err, store.ErrNotFound) {
		return errLayerIncomplete
	}
	return err
}

func layerKey(s string) bool { return len(s) == 64 && lowerHex(s, 64, 64) }

func layerView(key string, l meta.Layer) api.Layer {
	return api.Layer{Key: key, Tree: l.Tree, Files: l.Files, Bytes: l.Bytes, Base: l.BaseKey, CreatedAt: l.CreatedAt, LastUsedAt: l.LastUsedAt}
}

func (s *Server) getLayer(w http.ResponseWriter, r *http.Request, c call) error {
	key := r.PathValue("key")
	if !layerKey(key) {
		return store.ErrInvalid
	}
	l, err := s.index.Layer(r.Context(), c.claims.Repo, key)
	if err != nil {
		return err
	}
	if now := time.Now(); now.Sub(l.LastUsedAt) > layerTouchEvery {
		if err := s.index.TouchLayer(r.Context(), c.claims.Repo, key, now); err != nil {
			s.logger.WarnContext(r.Context(), "touch of a layer failed", "error", err)
		} else {
			l.LastUsedAt = now
		}
	}
	s.writeJSON(w, http.StatusOK, layerView(key, l))
	return nil
}

const (
	layersByBaseMax = 8
)

func (s *Server) listLayers(w http.ResponseWriter, r *http.Request, c call) error {
	base := r.URL.Query().Get("base")
	if !layerKey(base) {
		return store.ErrInvalid
	}
	rows, err := s.index.LayersByBase(r.Context(), c.claims.Repo, base, layersByBaseMax)
	if err != nil {
		return err
	}
	out := api.Layers{Layers: make([]api.Layer, 0, len(rows))}
	for i, l := range rows {
		if now := time.Now(); i == 0 && now.Sub(l.LastUsedAt) > layerTouchEvery {
			if err := s.index.TouchLayer(r.Context(), c.claims.Repo, l.Key, now); err != nil {
				s.logger.WarnContext(r.Context(), "touch of a layer failed", "error", err)
			} else {
				l.LastUsedAt = now
			}
		}
		out.Layers = append(out.Layers, layerView(l.Key, l))
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

// makeRoom drops rows oldest first, so a failed delete leaves the newest rows. The caps are soft: concurrent writes can
// pass them by their own number. The row of key is never dropped.
func (s *Server) makeRoom(ctx context.Context, repo, key string, bytes int64) error {
	if bytes > s.limits.LayerBytes {
		return errLayerQuota
	}
	rows, err := s.index.Layers(ctx, repo)
	if err != nil {
		return err
	}
	now := time.Now()
	var live []meta.Layer
	for _, l := range rows {
		if l.Key == key {
			continue
		}
		if now.Sub(l.LastUsedAt) > s.limits.LayerAge {
			if err := s.index.DeleteLayerIfUnused(ctx, repo, l.Key, l.LastUsedAt); err != nil {
				return err
			}
			continue
		}
		live = append(live, l)
	}
	room := s.limits.LayerBytes - bytes
	keep := 0
	for keep < len(live) && keep < s.limits.LayerRows-1 && live[keep].Bytes <= room {
		room -= live[keep].Bytes
		keep++
	}
	for _, l := range slices.Backward(live[keep:]) {
		if err := s.index.DeleteLayerIfUnused(ctx, repo, l.Key, l.LastUsedAt); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) putLayer(w http.ResponseWriter, r *http.Request, c call) error {
	key := r.PathValue("key")
	var req api.PutLayerRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	tree, err := parseSHA(req.Tree)
	if err != nil || !lowerHex(req.Tree, 40, 40) || !layerKey(key) || req.Files < 0 || req.Bytes < 0 || (req.Base != "" && !layerKey(req.Base)) {
		return store.ErrInvalid
	}
	if l, err := s.index.Layer(r.Context(), c.claims.Repo, key); err == nil {
		s.writeJSON(w, http.StatusOK, layerView(key, l))
		return nil
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.limits.LayerTimeout)
	defer cancel()
	l, err := s.storeLayer(ctx, r.WithContext(ctx), c, key, req, tree)
	if err != nil {
		if r.Context().Err() == nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return errLayerTimeout
		}
		return err
	}
	s.writeJSON(w, http.StatusOK, layerView(key, l))
	return nil
}

// storeLayer runs the check, the caps and the insert of a PUT under the time limit of ctx, which the reservation of
// memory and every store call share, so that no wait passes it.
func (s *Server) storeLayer(ctx context.Context, r *http.Request, c call, key string, req api.PutLayerRequest, tree gitpack.SHA) (meta.Layer, error) {
	release, err := s.reserve(r, s.limits.TreeReserve)
	if err != nil {
		return meta.Layer{}, err
	}
	hold := s.holding(r, s.limits.TreeReserve, release)
	defer hold.drop()
	files, bytes, err := s.layerClosure(ctx, c.repo, tree, func(treeBytes int64) error { return hold.grow(s.treeCost(treeBytes)) })
	if err != nil {
		return meta.Layer{}, err
	}
	if err := ctx.Err(); err != nil {
		return meta.Layer{}, err
	}
	if err := s.makeRoom(ctx, c.claims.Repo, key, bytes); err != nil {
		return meta.Layer{}, err
	}
	return s.fenced(c).PutLayer(ctx, c.claims.WS, c.claims.Epoch, c.claims.Repo, meta.Layer{Key: key, Tree: req.Tree, Files: files, Bytes: bytes, BaseKey: req.Base})
}

// layerClosure checks that the tree, its subtrees and the blobs of all of them exist. A bulk tree read looks up the
// size of every blob that it returns in batches, so the check never probes one object at a time. It proves that an
// object exists, not that its type fits its mode. A gitlink has no place in a layer. The reservation counts the
// sets that the walk keeps between reads.
func (s *Server) layerClosure(ctx context.Context, repo store.Repo, root gitpack.SHA, grow func(int64) error) (files, bytes int64, err error) {
	ctx, end := store.StartSpan(ctx, "vcs.layer.verify")
	var bulks int
	start := time.Now()
	var visited map[gitpack.SHA]struct{}
	var entries int
	defer func() {
		end(err, attribute.Int("trees", len(visited)), attribute.Int("entries", entries), attribute.Int64("blobs", files), attribute.Int("bulk_reads", bulks), attribute.Float64("walk_ms", float64(time.Since(start))/1e6))
	}()
	const perSHA = 96
	seen := map[gitpack.SHA]struct{}{}
	visited = seen
	frontier := []gitpack.SHA{root}
	first := true
	kept := func(b int64) error {
		if b > s.limits.LayerBulkBytes && !first {
			return store.ErrBulkStop
		}
		first = false
		return grow(b + int64(len(seen)+len(frontier))*perSHA)
	}
	for len(frontier) > 0 {
		next := frontier[len(frontier)-1]
		frontier = frontier[:len(frontier)-1]
		if _, ok := seen[next]; ok {
			continue
		}
		first = true
		bulks++
		got, err := s.objects.TreeBulk(ctx, repo, next, s.limits.LayerBulk, kept)
		if err != nil {
			return 0, 0, incomplete(err)
		}
		fresh := got[:0]
		for _, t := range got {
			if _, dup := seen[t.SHA]; dup {
				continue
			}
			seen[t.SHA] = struct{}{}
			entries += len(t.Entries)
			fresh = append(fresh, t)
		}
		if entries > maxLayerEntries {
			return 0, 0, store.ErrTooLarge
		}
		for _, t := range fresh {
			for _, e := range t.Entries {
				if e.Mode == 0o160000 || t.SHA == root && gitpack.ControlName(e.Name) {
					return 0, 0, store.ErrInvalid
				}
				if e.Mode != 0o40000 {
					files++
					bytes += e.Size
				}
				if _, ok := seen[e.SHA]; e.Mode == 0o40000 && !ok {
					frontier = append(frontier, e.SHA)
				}
			}
		}
	}
	return files, bytes, nil
}
