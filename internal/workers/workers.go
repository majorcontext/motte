package workers

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
)

var ErrDraining = errors.New("workers: group is draining")

type Group struct {
	ctx     context.Context
	cancel  context.CancelFunc
	mu      sync.Mutex
	closed  bool
	running map[string]int
	wg      sync.WaitGroup
}

func New(parent context.Context) *Group {
	ctx, cancel := context.WithCancel(parent)
	return &Group{ctx: ctx, cancel: cancel, running: map[string]int{}}
}

func (g *Group) Go(name string, fn func(context.Context)) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return fmt.Errorf("%w: %s", ErrDraining, name)
	}
	g.running[name]++
	g.wg.Go(func() {
		defer g.done(name)
		fn(g.ctx)
	})
	return nil
}

func (g *Group) done(name string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.running[name]--; g.running[name] == 0 {
		delete(g.running, name)
	}
}

func (g *Group) Running() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	names := make([]string, 0, len(g.running))
	for n := range g.running {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

func (g *Group) Drain(ctx context.Context) error {
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
	g.cancel()
	joined := make(chan struct{})
	go func() { g.wg.Wait(); close(joined) }()
	select {
	case <-joined:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("workers: drain gave up with %v running: %w", g.Running(), ctx.Err())
	}
}
