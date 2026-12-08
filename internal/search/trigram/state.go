package trigram

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/internal/mtsx"
)

var (
	ErrConflict = errors.New("trigram: the search state changed")
	ErrNoIndex  = errors.New("trigram: no index of the tree")
)

type Damage struct {
	Generation int64
	Keys       []string
}

type CorruptState struct {
	Generation int64
	Err        error
}

func (c *CorruptState) Error() string { return c.Err.Error() }

func (c *CorruptState) Unwrap() error { return c.Err }

type Layer struct {
	Key   string
	ID    mtsx.Identity
	Names int
}

type State struct {
	Generation int64
	RefGen     int64
	Tree       string
	Layers     []Layer
}

type Publisher interface {
	Load(ctx context.Context, ref string) (State, error)
	Retire(ctx context.Context, keys []string) error
	Swap(ctx context.Context, ref string, generation int64, next State, retired []string, notAfter time.Time) error
}

const AbsentHold = 24 * time.Hour

type MemPublisher struct {
	mu      sync.Mutex
	states  map[string]State
	retired map[string]time.Time
	Now     func() time.Time
	Fail    func(keys []string) error
}

func (p *MemPublisher) Load(_ context.Context, ref string) (State, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.states[ref]
	s.Layers = slices.Clone(s.Layers)
	return s, nil
}

func (p *MemPublisher) Retire(_ context.Context, keys []string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.Fail != nil {
		if err := p.Fail(keys); err != nil {
			return err
		}
	}
	p.mark(keys)
	return nil
}

func (p *MemPublisher) mark(keys []string) {
	if p.retired == nil {
		p.retired = map[string]time.Time{}
	}
	for _, k := range keys {
		p.retired[k] = p.now()
	}
}

func (p *MemPublisher) now() time.Time {
	if p.Now != nil {
		return p.Now()
	}
	return time.Now()
}

func (p *MemPublisher) Swap(_ context.Context, ref string, generation int64, next State, retired []string, notAfter time.Time) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !notAfter.IsZero() && p.now().After(notAfter) {
		return ErrDeadline
	}
	if p.states == nil {
		p.states = map[string]State{}
	}
	if p.states[ref].Generation != generation {
		return ErrConflict
	}
	for _, l := range next.Layers {
		delete(p.retired, l.Key)
	}
	p.mark(slices.DeleteFunc(slices.Clone(retired), func(k string) bool {
		return slices.ContainsFunc(next.Layers, func(l Layer) bool { return l.Key == k })
	}))
	next.Generation = generation + 1
	next.Layers = slices.Clone(next.Layers)
	p.states[ref] = next
	return nil
}

func (p *MemPublisher) Retired() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for k := range p.retired {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func (p *MemPublisher) Collect(ctx context.Context, store bucket.Store, cut time.Time) ([]string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	named := map[string]bool{}
	for _, s := range p.states {
		for _, l := range s.Layers {
			named[l.Key] = true
		}
	}
	var deleted []string
	for k, at := range p.retired {
		if named[k] {
			delete(p.retired, k)
			continue
		}
		if at.After(cut) {
			continue
		}
		v, err := store.Version(ctx, k)
		if errors.Is(err, bucket.ErrNotFound) {
			if !at.After(cut.Add(-AbsentHold)) {
				delete(p.retired, k)
			}
			continue
		}
		if err != nil {
			return deleted, err
		}
		if err := store.Delete(ctx, k, v); err != nil {
			return deleted, err
		}
		delete(p.retired, k)
		deleted = append(deleted, k)
	}
	slices.Sort(deleted)
	return deleted, nil
}
