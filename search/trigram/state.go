package trigram

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/majorcontext/motte/mtsx"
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

// State is the index of one immutable snapshot, Tree, named by the hex of a 20-byte id. A Publisher changes it only
// by a compare and swap on Generation; Generation 0 is no index.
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

// Collect deletes the retired files whose retirement is not after cut. remove deletes one file and reports found
// false for a file that is absent, which Collect forgets once AbsentHold has passed.
func (p *MemPublisher) Collect(ctx context.Context, remove func(ctx context.Context, key string) (found bool, err error), cut time.Time) ([]string, error) {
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
		found, err := remove(ctx, k)
		if err != nil {
			return deleted, err
		}
		if !found {
			if !at.After(cut.Add(-AbsentHold)) {
				delete(p.retired, k)
			}
			continue
		}
		delete(p.retired, k)
		deleted = append(deleted, k)
	}
	slices.Sort(deleted)
	return deleted, nil
}
