package store

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/attribute"
)

const (
	tailSmallPack = 1 << 20
	tailMinPacks  = 16
	tailMaxBytes  = 16 << 20
	tailMaxRuns   = 32
	tailMaxPacks  = 32
)

// smallPacks counts the packs of the repository that are smaller than tailSmallPack on average in their layer.
func (s *Service) smallPacks(ctx context.Context, repo Repo) (int, error) {
	m, _, err := s.loadManifest(ctx, repo)
	if err != nil {
		return 0, err
	}
	n := 0
	for _, e := range m.Layers {
		if e.NPacks > 0 && e.Bytes/int64(e.NPacks) < tailSmallPack {
			n += e.NPacks
		}
	}
	return n, nil
}

// compactTail rewrites the newest small packs of the repository, run by run, while there are at least tailMinPacks of
// them, at most tailMaxRuns times, whether or not maintenance runs, so that a repository that lands built does not make
// a walk read a pack for each commit. Each run holds the repository lock alone, for at most tailMaxBytes of packs, so
// a tail merge of a write can run between runs. The job has the time budget tailStepTime, and a run that the budget cuts
// before its writes writes nothing. It reports whether it compacted.
func (s *Service) compactTail(ctx context.Context, repo Repo) bool {
	ctx, done := s.stepCtx(ctx, tailStepTime)
	defer done()
	any := false
	for range tailMaxRuns {
		n, err := s.smallPacks(ctx, repo)
		if err != nil || n < s.tailMin {
			return any
		}
		cctx, end := StartRootSpan(ctx, "vcs.tail_compact", attribute.Int("small_packs", n))
		var did bool
		var held time.Duration
		err = s.locked(cctx, repo, func() (err error) {
			start := time.Now()
			defer func() { held = time.Since(start) }()
			if now, err := s.smallPacks(cctx, repo); err != nil || now < s.tailMin {
				return err
			}
			did, err = s.compactBounded(cctx, repo, formatGit, tailMaxBytes, s.tailPacks)
			return err
		})
		if errors.Is(err, errNoMemory) {
			did, err = false, nil
		}
		end(err, attribute.Bool("compacted", did), attribute.Float64("lock_ms", float64(held)/1e6))
		if err != nil {
			if ctx.Err() == nil {
				s.logger.Warn("the small packs were not compacted", "error", err.Error())
			}
			return any
		}
		if !did {
			return any
		}
		any = true
	}
	return any
}
