package store

import (
	"cmp"
	"context"
	"slices"

	"go.majorcontext.com/motte/internal/midx"
)

const (
	WarmRecordLayerBytes = 32 << 20
	WarmRecordTotalBytes = 48 << 20
)

type WarmedRecords struct {
	Layers int
	Bytes  int64
}

type warmCandidate struct {
	prefix string
	e      midx.Entry
	bytes  int64
}

// WarmRecords reads the record blocks of the directory layers of repos into the layer cache, so that a lookup on one
// of them makes no read of the bucket. It chooses from the entries of the manifests and loads the handle of a layer
// only when it reads that layer. It takes the smallest layers first, so that the most layers are warm, and stops at
// the first layer larger than layerBytes or than what is left of totalBytes. It stops too when a load or a read evicts
// from the layer cache or the handle cache, because a layer that it reads then only evicts another, and it does not
// count the layer that caused the eviction. It returns the first error.
func (s *Service) WarmRecords(ctx context.Context, repos []Repo, layerBytes, totalBytes int64) (WarmedRecords, error) {
	var cands []warmCandidate
	for _, repo := range repos {
		v, err := s.view(ctx, repo)
		if err != nil {
			return WarmedRecords{}, err
		}
		for _, e := range v.layers {
			if !e.IsNative() && !e.IsIndex() {
				cands = append(cands, warmCandidate{v.prefix, e, int64(e.Objects) * midx.RecordSize})
			}
		}
	}
	slices.SortStableFunc(cands, func(a, b warmCandidate) int { return cmp.Compare(a.bytes, b.bytes) })
	var out WarmedRecords
	evicted := s.evictionMark()
	for _, c := range cands {
		if c.bytes > layerBytes || out.Bytes+c.bytes > totalBytes {
			break
		}
		h, err := s.layer(ctx, c.prefix, c.e)
		if err != nil {
			return out, err
		}
		if s.evictionMark() != evicted {
			break
		}
		if h.dl.dir == nil {
			continue
		}
		if !s.recordsCached(h) {
			if err := s.warmLayer(ctx, h, &h.dl); err != nil {
				return out, err
			}
		}
		if s.evictionMark() != evicted || !s.recordsCached(h) {
			break
		}
		out.Layers++
		out.Bytes += int64(h.dl.dir.N) * midx.RecordSize
	}
	return out, nil
}

func (s *Service) evictionMark() int64 {
	st := s.CacheStats()
	return int64(s.icache.evictions()) + st.HandleEvictions + st.HandleSpills
}

func (s *Service) recordsCached(h *layerH) bool {
	for i := range h.dl.dir.Blocks() {
		if _, ok := s.icache.peek(blockKey{h.key, i}); !ok {
			return false
		}
	}
	return true
}
