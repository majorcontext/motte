package server

import (
	"context"
	"errors"

	"github.com/majorcontext/motte/internal/workers"
)

func (s *Server) Start(g *workers.Group, compaction bool) error {
	s.maintaining.Store(compaction)
	err := errors.Join(
		g.Go("deliver", func(ctx context.Context) { _ = s.Run(ctx) }),
		g.Go("warm", s.Warm),
		g.Go("sweep", s.Sweep),
	)
	if compaction {
		err = errors.Join(err, g.Go("maintain", s.Compact))
	}
	return err
}
