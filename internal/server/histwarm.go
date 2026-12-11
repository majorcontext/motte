package server

import (
	"context"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/history"
	"go.majorcontext.com/motte/internal/store"
)

const (
	warmBytes    = 12 << 20
	warmPairCost = 64
	warmPairs    = 4096
)

type warmPair struct{ a, b history.SHA }

// The memory of the warm-up is part of the reservation of the request, so that the growth of the page never competes
// with it.
func (q *histReq) warmLog(reader *store.Reader, start history.SHA, n int) (stop func() string) {
	ctx, cancel := context.WithCancel(q.ctx)
	done := make(chan string, 1)
	go func() { done <- warmLevels(ctx, reader, start, n) }()
	return func() string {
		cancel()
		return <-done
	}
}

func warmLevels(ctx context.Context, reader *store.Reader, start history.SHA, n int) string {
	var commits, trees []gitpack.SHA
	cur := start
	for len(commits) <= n {
		tree, parents, _, ok, err := reader.GraphCommit(ctx, cur)
		if err != nil || !ok {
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
	var cost int64
	parsed := map[history.SHA][]history.Entry{}
	seen := map[warmPair]bool{}
	var level []warmPair
	for i := 0; i+1 < len(trees) && i < n; i++ {
		p := warmPair{trees[i+1], trees[i]}
		seen[p] = true
		level = append(level, p)
	}
	before := func(size int64) error {
		if cost+3*size > warmBytes {
			return errPeak
		}
		return nil
	}
	for len(level) > 0 {
		if ctx.Err() != nil {
			return "stopped"
		}
		var ids []gitpack.SHA
		for _, p := range level {
			for _, id := range []history.SHA{p.a, p.b} {
				if id == (history.SHA{}) {
					continue
				}
				if _, ok := parsed[id]; !ok {
					parsed[id] = nil
					ids = append(ids, id)
				}
			}
		}
		cost += int64(len(level)) * warmPairCost
		if cost > warmBytes {
			return "stopped"
		}
		if len(ids) > 0 {
			reader.Prefetch(ctx, ids)
		}
		for _, id := range ids {
			if ctx.Err() != nil {
				return "stopped"
			}
			typ, data, err := reader.GetCharged(ctx, id, before)
			if err != nil || typ != gitpack.Tree {
				return "stopped"
			}
			entries, err := history.ParseTree(data)
			if err != nil {
				return "stopped"
			}
			parsed[id] = entries
			cost += 3 * int64(len(data))
		}
		var next []warmPair
		for _, p := range level {
			history.DirPairs(parsed[p.a], parsed[p.b], func(a, b *history.SHA) {
				var np warmPair
				if a != nil {
					np.a = *a
				}
				if b != nil {
					np.b = *b
				}
				if len(next) < warmPairs && !seen[np] {
					seen[np] = true
					next = append(next, np)
				}
			})
		}
		level = next
	}
	return "ran"
}
