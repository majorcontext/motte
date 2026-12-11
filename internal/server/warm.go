package server

import (
	"context"
	"time"

	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/store"
)

const (
	warmParallel = 16
	warmRetry    = 5 * time.Second
)

// Warm opens the pack index of every repo that has a manifest, so that the first object read does not fetch an index.
// It retries until it succeeds or ctx ends, and /ready answers 503 until then.
func (s *Server) Warm(ctx context.Context) {
	for {
		err := s.warm(ctx)
		if err == nil {
			s.cold.Store(false)
			return
		}
		s.logger.Error("pack index warm-up failed", "error", err)
		if clock.Wait(ctx, s.clock, warmRetry) != nil {
			return
		}
	}
}

func (s *Server) warm(ctx context.Context) error {
	all, err := s.index.ManifestRepos(ctx)
	if err != nil {
		return err
	}
	rs := make([]store.Repo, 0, len(all))
	for _, text := range all {
		repo, err := store.ParseRepo(text)
		if err != nil {
			return err
		}
		rs = append(rs, repo)
	}
	start, before := s.clock.Now(), s.objects.CacheStats()
	if err := s.objects.Warm(ctx, rs, warmParallel); err != nil {
		return err
	}
	after := s.objects.CacheStats()
	s.logger.Info("pack index warm-up done", "repos", len(rs), "loads", after.HandleLoads-before.HandleLoads,
		"cache_bytes", after.HandleResident, "stopped_at_eviction",
		after.HandleEvictions+after.HandleSpills > before.HandleEvictions+before.HandleSpills,
		"duration_ms", s.clock.Since(start).Milliseconds())
	start = s.clock.Now()
	rec, err := s.objects.WarmRecords(ctx, rs, store.WarmRecordLayerBytes, store.WarmRecordTotalBytes)
	if err != nil {
		return err
	}
	s.logger.Info("midx records warmed", "layers", rec.Layers, "bytes", rec.Bytes,
		"duration_ms", s.clock.Since(start).Milliseconds())
	return nil
}
