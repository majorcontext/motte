package server

import (
	"context"
	"sync"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/history"
	"go.majorcontext.com/motte/internal/store"
)

const (
	warmBytes      = 12 << 20
	warmTree       = 512 << 10
	warmLevelPairs = 4096
	warmPairsTotal = 16384
)

type warmPair struct{ a, b history.SHA }

type histWarm struct {
	cancel  context.CancelFunc
	done    chan struct{}
	outcome string
	once    sync.Once
}

// startWarm reads ahead the trees that the changes of the first n rows of a log page read, while the page builds its
// first row. It takes its 12 MiB with TryReserve after the first reservation of the request and starts nothing when
// they are not free, and the page stops it before it asks for more memory than it has, so the warm-up never takes
// memory that the page would have had. A panic in it ends it and cannot end the process.
func (q *histReq) startWarm(reader *store.Reader, start history.SHA, n int) *histWarm {
	w := &histWarm{done: make(chan struct{})}
	rel, ok := q.s.objects.TryReserve(warmBytes)
	if !ok {
		w.outcome = "skipped"
		close(w.done)
		return w
	}
	ctx, cancel := context.WithCancel(q.ctx)
	w.cancel = cancel
	reader = reader.WithRangeSlots(max(1, q.s.limits.HistoryRequestRanges/2), q.s.hpool.acquire)
	go func() {
		defer close(w.done)
		defer rel()
		defer func() {
			if recover() != nil {
				w.outcome = "panic"
			}
		}()
		w.outcome = warmLevels(ctx, reader, start, n)
	}()
	return w
}

func (w *histWarm) stop() string {
	w.once.Do(func() {
		if w.cancel != nil {
			w.cancel()
		}
	})
	<-w.done
	return w.outcome
}

func warmLevels(ctx context.Context, reader *store.Reader, start history.SHA, n int) string {
	var commits, trees []gitpack.SHA
	cur := start
	whole := true
	for len(commits) <= n {
		tree, parents, _, ok, err := reader.GraphCommit(ctx, cur)
		if err != nil || !ok {
			whole = false
			break
		}
		commits = append(commits, cur)
		trees = append(trees, tree)
		if len(parents) == 0 {
			break
		}
		cur = parents[0]
	}
	if len(commits) < 2 {
		return "stopped"
	}
	reader.Prefetch(ctx, commits)
	fetch := func(id history.SHA) []history.Entry {
		if id == (history.SHA{}) {
			return nil
		}
		typ, data, err := reader.GetCharged(ctx, id, func(size int64) error {
			if size > warmTree {
				return errPeak
			}
			return nil
		})
		if err != nil || typ != gitpack.Tree {
			whole = false
			return nil
		}
		entries, err := history.ParseTree(data)
		if err != nil {
			whole = false
			return nil
		}
		return entries
	}
	seen := map[warmPair]bool{}
	var level []warmPair
	for i := 0; i+1 < len(trees) && i < n; i++ {
		if p := (warmPair{trees[i+1], trees[i]}); !seen[p] {
			seen[p] = true
			level = append(level, p)
		}
	}
	for len(level) > 0 && whole {
		var ids []gitpack.SHA
		for _, p := range level {
			for _, id := range []history.SHA{p.a, p.b} {
				if id != (history.SHA{}) {
					ids = append(ids, id)
				}
			}
		}
		reader.Prefetch(ctx, ids)
		var next []warmPair
		for _, p := range level {
			if ctx.Err() != nil {
				return "stopped"
			}
			history.DirPairs(fetch(p.a), fetch(p.b), func(a, b *history.SHA) bool {
				var np warmPair
				if a != nil {
					np.a = *a
				}
				if b != nil {
					np.b = *b
				}
				if seen[np] {
					return ctx.Err() == nil
				}
				if len(next) >= warmLevelPairs || len(seen) >= warmPairsTotal {
					whole = false
					return false
				}
				seen[np] = true
				next = append(next, np)
				return ctx.Err() == nil
			})
		}
		level = next
	}
	if !whole || ctx.Err() != nil {
		return "stopped"
	}
	return "ran"
}
