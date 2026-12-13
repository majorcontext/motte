package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

const (
	smallDrainBodies  = 256
	smallDrainBytes   = 32 << 20
	smallDrainTimeout = 10 * time.Second
	smallDrainTries   = 3
	smallPackEvery    = 5 * time.Second
	smallPruneEvery   = time.Hour
	smallPrunePage    = 1000
	smallHighWater    = smallRepoBytes / 4 * 3
	smallLowWater     = smallRepoBytes / 2
)

type SmallAdmission struct{ High, Low int64 }

type smallAdmission struct {
	marks   SmallAdmission
	mu      sync.Mutex
	held    map[string]int64
	blocked map[string]bool
}

func newSmallAdmission(marks SmallAdmission) *smallAdmission {
	return &smallAdmission{marks: marks, held: map[string]int64{}, blocked: map[string]bool{}}
}

func (a *smallAdmission) open(repo string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return !a.blocked[repo]
}

func (a *smallAdmission) added(repo string, n int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.held[repo] += n
	if a.held[repo] > a.marks.High {
		a.blocked[repo] = true
	}
}

func (a *smallAdmission) drained(repo string, n int64, empty bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.held[repo] = max(a.held[repo]-n, 0)
	if empty {
		a.held[repo] = 0
	}
	if a.held[repo] < a.marks.Low {
		delete(a.blocked, repo)
	}
	if a.held[repo] == 0 {
		delete(a.held, repo)
	}
}

func (s *Server) drainRepo(ctx context.Context, repoText, trigger string, lim store.DrainLimits) (store.DrainResult, error) {
	repo, err := store.ParseRepo(repoText)
	if err != nil {
		return store.DrainResult{}, nil
	}
	lim.Trigger = trigger
	res, err := s.objects.Drain(ctx, repo, lim)
	s.admission.drained(repoText, int64(res.Bytes), res.Empty)
	return res, err
}

func (s *Server) drainBefore(ctx context.Context, repoText string, targets ...string) error {
	if s.small == nil {
		return nil
	}
	repo, err := store.ParseRepo(repoText)
	if err != nil {
		return nil
	}
	var shas []gitpack.SHA
	for _, t := range targets {
		if sha, err := gitpack.ParseSHA(t); err == nil {
			shas = append(shas, sha)
		}
	}
	dctx, cancel := context.WithTimeout(ctx, smallDrainTimeout)
	defer cancel()
	lim := s.limits.SmallDrain
	for range smallDrainTries {
		var res store.DrainResult
		if res, err = s.drainRepo(dctx, repoText, store.TriggerRef, lim); err != nil {
			break
		}
		lim.Bodies, lim.Bytes = lim.Bodies-res.Bodies, lim.Bytes-res.Bytes
		var state store.PackState
		if state, err = s.objects.PackStateOf(dctx, repo, shas); err != nil {
			break
		}
		if state == store.Packed {
			return nil
		}
		if state == store.Absent {
			return store.ErrNotFound
		}
		err = store.ErrBusy
		if lim.Bodies <= 0 || lim.Bytes <= 0 {
			break
		}
	}
	switch {
	case errors.Is(err, store.ErrBusy), errors.Is(err, store.ErrNotFound):
		return err
	case ctx.Err() != nil:
		return ctx.Err()
	}
	s.logger.ErrorContext(ctx, "drain before a ref write failed", "error", logSafe(err))
	return fmt.Errorf("%w: %w", store.ErrBusy, err)
}

func (s *Server) drainHint(w http.ResponseWriter, r *http.Request, c call) error {
	ctx, cancel := context.WithTimeout(r.Context(), smallDrainTimeout)
	defer cancel()
	if _, err := s.drainRepo(ctx, c.claims.Repo, store.TriggerHint, s.limits.SmallDrain); err != nil && !errors.Is(err, store.ErrBusy) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		s.logger.WarnContext(ctx, "drain hint failed", "error", logSafe(err))
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) runSmall(ctx context.Context) {
	var pruned time.Time
	for {
		s.packSmall(ctx)
		if now := s.clock.Now(); pruned.IsZero() || now.Sub(pruned) >= smallPruneEvery {
			pruned = now
			s.pruneSmall(ctx, now)
		}
		if clock.Wait(ctx, s.clock, smallPackEvery) != nil {
			return
		}
	}
}

func (s *Server) packSmall(ctx context.Context) {
	repos, err := s.small.SmallRepos(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.ErrorContext(ctx, "small repo list failed", "error", logSafe(err))
		}
		return
	}
	for _, repo := range repos {
		if ctx.Err() != nil {
			return
		}
		dctx, cancel := context.WithTimeout(ctx, smallDrainTimeout)
		_, err := s.drainRepo(dctx, repo, "background", store.DrainLimits{Bodies: smallDrainBodies, Bytes: smallDrainBytes})
		cancel()
		if err != nil && ctx.Err() == nil && !errors.Is(err, store.ErrBusy) {
			s.logger.ErrorContext(ctx, "small drain failed", "error", logSafe(err))
		}
	}
}

func (s *Server) pruneSmall(ctx context.Context, now time.Time) {
	for {
		n, err := s.small.PruneSmallDecisions(ctx, now, smallPrunePage)
		if err != nil {
			if ctx.Err() == nil {
				s.logger.ErrorContext(ctx, "small decision prune failed", "error", logSafe(err))
			}
			return
		}
		if n < smallPrunePage {
			return
		}
	}
}
