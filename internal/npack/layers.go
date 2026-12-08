package npack

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"

	"golang.org/x/sync/errgroup"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/midx"
)

const (
	fanout       = 16
	filterFanout = 64
)

type Layers []*Pack

type Stat struct {
	Kind    gitpack.Type
	Logical int64
	Found   bool
}

func (l Layers) load(ctx context.Context, graphs bool) error {
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(filterFanout)
	for _, p := range l {
		if !graphs && p.filterLen != 0 && p.filter.peek() == nil {
			g.Go(func() error { _, err := p.mayHold(gctx, gitpack.SHA{}); return err })
		}
		if graphs && p.graphLen != 0 && p.graph.peek() == nil {
			g.Go(func() error { _, err := p.Graph(gctx); return err })
		}
	}
	return g.Wait()
}

func (l Layers) Commit(ctx context.Context, oid gitpack.SHA) (midx.Commit, bool, error) {
	if err := l.load(ctx, true); err != nil {
		return midx.Commit{}, false, err
	}
	for _, p := range l {
		if g := p.graph.peek(); g != nil {
			if c, ok := g.Commit(oid); ok {
				return c, true, nil
			}
		}
	}
	kind, body, err := l.Object(ctx, oid, MaxLogical)
	if errors.Is(err, ErrNotFound) {
		return midx.Commit{}, false, nil
	}
	if err != nil {
		return midx.Commit{}, false, err
	}
	c, ok := midx.ParseCommit(oid, body)
	if kind != gitpack.Commit || !ok {
		return midx.Commit{}, false, ErrNotCommit
	}
	return c, true, nil
}

func (l Layers) Lookup(ctx context.Context, oid gitpack.SHA) (Entry, *Pack, error) {
	if err := l.load(ctx, false); err != nil {
		return Entry{}, nil, err
	}
	for _, p := range l {
		e, ok, err := p.Lookup(ctx, oid)
		if err != nil {
			return Entry{}, nil, err
		}
		if ok {
			return e, p, nil
		}
	}
	return Entry{}, nil, ErrNotFound
}

type Found struct {
	Entry
	Pack int
	OK   bool
}

func (l Layers) StatMany(ctx context.Context, oids []gitpack.SHA) ([]Stat, error) {
	fs, err := l.EntryMany(ctx, oids)
	if err != nil {
		return nil, err
	}
	out := make([]Stat, len(oids))
	for i, f := range fs {
		if f.OK {
			out[i] = Stat{Kind: f.Kind, Logical: int64(f.Logical), Found: true}
		}
	}
	return out, nil
}

func (l Layers) EntryMany(ctx context.Context, oids []gitpack.SHA) ([]Found, error) {
	if err := l.load(ctx, false); err != nil {
		return nil, err
	}
	out := make([]Found, len(oids))
	left := make([]int, len(oids))
	for i := range left {
		left[i] = i
	}
	for k, p := range l {
		if len(left) == 0 {
			break
		}
		byPage := map[int][]int{}
		for _, i := range left {
			if ok, err := p.mayHold(ctx, oids[i]); err != nil {
				return nil, err
			} else if !ok {
				continue
			}
			if pg := p.pageOf(oids[i]); pg >= 0 {
				byPage[pg] = append(byPage[pg], i)
			}
		}
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(fanout)
		for _, pg := range slices.Sorted(maps.Keys(byPage)) {
			idx := byPage[pg]
			g.Go(func() error {
				es, err := p.page(gctx, pg)
				if err != nil {
					return err
				}
				for _, i := range idx {
					if j, ok := sort.Find(len(es), func(j int) int { return bytes.Compare(oids[i][:], es[j].OID[:]) }); ok {
						out[i] = Found{Entry: es[j], Pack: k, OK: true}
					}
				}
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			return nil, err
		}
		next := left[:0]
		for _, i := range left {
			if !out[i].OK {
				next = append(next, i)
			}
		}
		left = next
	}
	return out, nil
}

func (l Layers) Object(ctx context.Context, oid gitpack.SHA, limit int64) (gitpack.Type, []byte, error) {
	e, p, err := l.Lookup(ctx, oid)
	if err != nil {
		return 0, nil, err
	}
	if e.Logical > uint64(limit) {
		return 0, nil, gitpack.ErrTooLarge
	}
	var body []byte
	if e.Rep == Concat {
		body, err = l.span(ctx, p, e, 0, int64(e.Logical))
	} else {
		body, err = p.body(ctx, e)
	}
	if err != nil {
		return 0, nil, err
	}
	if gitpack.Hash(e.Kind, body) != oid {
		return 0, nil, ErrCorrupt
	}
	return e.Kind, body, nil
}

func (l Layers) ReadAt(ctx context.Context, oid gitpack.SHA, off, n int64) ([]byte, error) {
	e, p, err := l.Lookup(ctx, oid)
	if err != nil {
		return nil, err
	}
	if off < 0 || n < 0 || uint64(off) > e.Logical {
		return nil, fmt.Errorf("npack: range %d+%d outside %d bytes", off, n, e.Logical)
	}
	n = min(n, int64(e.Logical)-off)
	if e.Rep == Concat {
		return l.span(ctx, p, e, off, n)
	}
	body, err := p.body(ctx, e)
	if err != nil {
		return nil, err
	}
	if gitpack.Hash(e.Kind, body) != oid {
		return nil, ErrCorrupt
	}
	return body[off : off+n], nil
}

func (l Layers) span(ctx context.Context, p *Pack, e Entry, off, n int64) ([]byte, error) {
	recipe, err := p.Record(ctx, e)
	if err != nil {
		return nil, err
	}
	out := make([]byte, n)
	if n == 0 {
		return out, nil
	}
	first, last := off/ChunkSize, (off+n-1)/ChunkSize
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(fanout)
	for c := first; c <= last; c++ {
		g.Go(func() error {
			want := min(int64(e.Logical)-c*ChunkSize, ChunkSize)
			data, err := l.chunk(gctx, gitpack.SHA(recipe[20*c:20*c+20]), want)
			if err != nil {
				return err
			}
			lo, hi := max(off, c*ChunkSize), min(off+n, c*ChunkSize+want)
			copy(out[lo-off:hi-off], data[lo-c*ChunkSize:hi-c*ChunkSize])
			return nil
		})
	}
	return out, g.Wait()
}

func (l Layers) chunk(ctx context.Context, cid gitpack.SHA, want int64) ([]byte, error) {
	e, p, err := l.Lookup(ctx, cid)
	if errors.Is(err, ErrNotFound) {
		return nil, fmt.Errorf("%w: chunk %s", ErrNotFound, cid)
	}
	if err != nil {
		return nil, err
	}
	if e.Kind != gitpack.Blob || e.Rep == Concat || int64(e.Logical) != want {
		return nil, ErrCorrupt
	}
	data, err := p.body(ctx, e)
	if err != nil {
		return nil, err
	}
	if gitpack.Hash(gitpack.Blob, data) != cid {
		return nil, ErrCorrupt
	}
	return data, nil
}

func GitBytes(kind gitpack.Type, body []byte) []byte {
	return append(fmt.Appendf(nil, "%s %d\x00", kind, len(body)), body...)
}
