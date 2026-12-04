package server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/meta"
)

const (
	maxLayerEntries = 4 << 20
	layerTouchEvery = time.Hour
)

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
	return api.Layer{Key: key, Tree: l.Tree, Files: l.Files, Bytes: l.Bytes, CreatedAt: l.CreatedAt, LastUsedAt: l.LastUsedAt}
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

// makeRoom admits a layer under the caps. The caps are soft: concurrent writes can pass them by their own number. A dropped row
// frees no object.
func (s *Server) makeRoom(ctx context.Context, repo string, bytes int64) error {
	rows, err := s.index.Layers(ctx, repo)
	if err != nil {
		return err
	}
	now := time.Now()
	var live []meta.Layer
	for _, l := range rows {
		if now.Sub(l.LastUsedAt) > s.limits.LayerAge {
			if err := s.index.DeleteLayer(ctx, repo, l.Key); err != nil {
				return err
			}
			continue
		}
		live = append(live, l)
	}
	var drop []meta.Layer
	for len(live) >= s.limits.LayerRows {
		drop = append(drop, live[len(live)-1])
		live = live[:len(live)-1]
	}
	room := s.limits.LayerBytes - bytes
	if room < 0 {
		return errLayerQuota
	}
	for _, l := range live {
		if l.Bytes > room {
			return errLayerQuota
		}
		room -= l.Bytes
	}
	for _, l := range drop {
		if err := s.index.DeleteLayer(ctx, repo, l.Key); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) putLayer(w http.ResponseWriter, r *http.Request, c call) error {
	key := r.PathValue("key")
	var req api.PutLayerRequest
	if err := decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	tree, err := parseSHA(req.Tree)
	if err != nil || !lowerHex(req.Tree, 40, 40) || !layerKey(key) || req.Files < 0 || req.Bytes < 0 {
		return store.ErrInvalid
	}
	if l, err := s.index.Layer(r.Context(), c.claims.Repo, key); err == nil {
		s.writeJSON(w, http.StatusOK, layerView(key, l))
		return nil
	}
	release, err := s.reserve(r, s.limits.TreeReserve)
	if err != nil {
		return err
	}
	hold := s.holding(r, s.limits.TreeReserve, release)
	defer hold.drop()
	files, bytes, err := s.layerClosure(r.Context(), c.repo, tree, func(treeBytes int64) error { return hold.grow(s.treeCost(treeBytes)) })
	if err != nil {
		return err
	}
	if err := s.makeRoom(r.Context(), c.claims.Repo, bytes); err != nil {
		return err
	}
	l, err := s.index.PutLayer(r.Context(), c.claims.WS, c.claims.Epoch, c.claims.Repo, meta.Layer{Key: key, Tree: req.Tree, Files: files, Bytes: bytes})
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, layerView(key, l))
	return nil
}

// layerClosure checks that the tree, its subtrees and the blobs of all of them exist. A bulk tree read looks up the
// size of every blob that it returns in batches, so the check never probes one object at a time. It proves that an
// object exists, not that its type fits its mode. A gitlink has no place in a layer. The reservation counts the
// sets that the walk keeps between reads.
func (s *Server) layerClosure(ctx context.Context, repo store.Repo, root gitpack.SHA, grow func(int64) error) (files, bytes int64, err error) {
	const perSHA = 96
	seen := map[gitpack.SHA]struct{}{}
	frontier := []gitpack.SHA{root}
	entries := 0
	kept := func(b int64) error { return grow(b + int64(len(seen)+len(frontier))*perSHA) }
	for len(frontier) > 0 {
		next := frontier[len(frontier)-1]
		frontier = frontier[:len(frontier)-1]
		if _, ok := seen[next]; ok {
			continue
		}
		trees, err := s.objects.TreeBulk(ctx, repo, next, s.limits.LayerBulk, kept)
		if err != nil {
			return 0, 0, incomplete(err)
		}
		fresh := trees[:0]
		for _, t := range trees {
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
				if e.Mode == 0o160000 {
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
