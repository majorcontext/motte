package server

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/majorcontext/motte/internal/clock"
	"github.com/majorcontext/motte/internal/store"
)

type CompactionConfig struct {
	Interval time.Duration
	Grace    time.Duration
	Workers  int
	Step     time.Duration
}

const (
	defaultMaintainWorkers = 2
	yieldedPause           = time.Second
)

func (c CompactionConfig) withDefaults() CompactionConfig {
	if c.Interval <= 0 {
		c.Interval = 30 * time.Second
	}
	if c.Grace <= 0 {
		c.Grace = store.DefaultGrace
	}
	if c.Workers <= 0 {
		c.Workers = defaultMaintainWorkers
	}
	return c
}

func (c CompactionConfig) budgets() store.Budgets {
	b := store.DefaultBudgets()
	if c.Step > 0 {
		b.Compact.Time, b.Merge.Time = c.Step, c.Step
	}
	return b
}

type maintState struct {
	mu   sync.Mutex
	last map[string]store.Result
}

func (m *maintState) get(r store.Repo) (store.Result, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	res, ok := m.last[r.String()]
	return res, ok
}

func (m *maintState) retain(repos []store.Repo) {
	keep := make(map[string]bool, len(repos))
	for _, r := range repos {
		keep[r.String()] = true
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	maps.DeleteFunc(m.last, func(name string, _ store.Result) bool { return !keep[name] })
}

func (m *maintState) put(r store.Repo, res store.Result) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.last == nil {
		m.last = map[string]store.Result{}
	}
	m.last[r.String()] = res
}

func (s *Server) Compact(ctx context.Context) {
	for {
		wait := s.compaction.Interval
		if s.compactPass(ctx) {
			wait = min(wait, yieldedPause)
		}
		if clock.Wait(ctx, s.clock, wait) != nil {
			return
		}
	}
}

func (s *Server) compactPass(ctx context.Context) bool {
	all, err := s.index.ManifestRepos(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.ErrorContext(ctx, "maintenance could not list repositories", "error", logSafe(err))
		}
		return false
	}
	repos := make([]store.Repo, 0, len(all))
	for _, text := range all {
		if repo, err := store.ParseRepo(text); err == nil {
			repos = append(repos, repo)
		}
	}
	s.maint.retain(repos)
	return s.maintainRepos(ctx, repos)
}

func (s *Server) maintainRepos(ctx context.Context, repos []store.Repo) bool {
	rank := func(r store.Repo) (int, int) {
		res, seen := s.maint.get(r)
		switch {
		case !seen:
			return 0, 0
		case res.Yielded:
			return 1, -res.Layers
		}
		return 2, -res.Layers
	}
	slices.SortStableFunc(repos, func(a, b store.Repo) int {
		ac, al := rank(a)
		bc, bl := rank(b)
		if ac != bc {
			return ac - bc
		}
		return al - bl
	})
	budgets := s.compaction.budgets()
	sem := make(chan struct{}, s.compaction.Workers)
	var wg sync.WaitGroup
	var yielded atomic.Bool
	for _, repo := range repos {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return yielded.Load()
		}
		wg.Go(func() {
			defer func() { <-sem }()
			res, err := s.maintain(ctx, repo, budgets)
			if err != nil {
				if ctx.Err() == nil {
					s.logger.ErrorContext(ctx, "maintenance of a repository failed", "repo", repo.String(), "error", logSafe(err))
				}
				return
			}
			s.maint.put(repo, res)
			if res.Yielded {
				yielded.Store(true)
			}
		})
	}
	wg.Wait()
	return yielded.Load()
}
