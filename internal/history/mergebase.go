package history

import (
	"container/heap"
	"context"
	"errors"
	"slices"
)

var ErrTooLarge = errors.New("history: walk over its bound")

type Node struct {
	Parents []SHA
	Time    int64
}

type Graph interface {
	Node(ctx context.Context, id SHA) (Node, error)
}

type Bounds struct {
	Steps   int
	Commits int
}

type Stats struct {
	Steps   int
	Commits int
}

const (
	paintA = 1 << iota
	paintB
	stale
)

type entry struct {
	id   SHA
	time int64
	seq  int
}

type queue []entry

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	if q[i].time != q[j].time {
		return q[i].time > q[j].time
	}
	return q[i].seq < q[j].seq
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)   { *q = append(*q, x.(entry)) }
func (q *queue) Pop() any {
	old := *q
	x := old[len(old)-1]
	*q = old[:len(old)-1]
	return x
}

type painter struct {
	g        Graph
	bounds   Bounds
	stats    *Stats
	nodes    map[SHA]Node
	flags    map[SHA]uint8
	live     map[SHA]int
	nonstale int
	q        queue
	seq      int
}

func (p *painter) charge() error {
	p.stats.Steps++
	if p.stats.Steps > p.bounds.Steps {
		return ErrTooLarge
	}
	return nil
}

func (p *painter) node(ctx context.Context, id SHA) (Node, error) {
	if n, ok := p.nodes[id]; ok {
		return n, nil
	}
	n, err := p.g.Node(ctx, id)
	if err != nil {
		return Node{}, err
	}
	p.nodes[id] = n
	if len(p.nodes) > p.bounds.Commits {
		return Node{}, ErrTooLarge
	}
	return n, nil
}

func (p *painter) mark(id SHA, f uint8) {
	old := p.flags[id]
	p.flags[id] = old | f
	if old&stale == 0 && f&stale != 0 {
		p.nonstale -= p.live[id]
	}
}

func (p *painter) push(ctx context.Context, id SHA) error {
	n, err := p.node(ctx, id)
	if err != nil {
		return err
	}
	p.seq++
	heap.Push(&p.q, entry{id, n.Time, p.seq})
	p.live[id]++
	if p.flags[id]&stale == 0 {
		p.nonstale++
	}
	return nil
}

func (p *painter) pop() entry {
	e := heap.Pop(&p.q).(entry)
	p.live[e.id]--
	if p.flags[e.id]&stale == 0 {
		p.nonstale--
	}
	return e
}

func (p *painter) paint(ctx context.Context, one []SHA, two []SHA) ([]SHA, error) {
	p.flags, p.live, p.q, p.nonstale = map[SHA]uint8{}, map[SHA]int{}, nil, 0
	var result []SHA
	for _, side := range []struct {
		ids []SHA
		f   uint8
	}{{one, paintA}, {two, paintB}} {
		for _, id := range side.ids {
			p.mark(id, side.f)
			if err := p.push(ctx, id); err != nil {
				return nil, err
			}
		}
	}
	for p.nonstale > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		e := p.pop()
		if err := p.charge(); err != nil {
			return nil, err
		}
		f := p.flags[e.id] & (paintA | paintB | stale)
		if f&(paintA|paintB) == paintA|paintB {
			if !slices.Contains(result, e.id) {
				result = append(result, e.id)
			}
			f |= stale
		}
		for _, parent := range p.nodes[e.id].Parents {
			if err := p.charge(); err != nil {
				return nil, err
			}
			if p.flags[parent]&f == f {
				continue
			}
			p.mark(parent, f)
			if err := p.push(ctx, parent); err != nil {
				return nil, err
			}
		}
	}
	var out []SHA
	for _, id := range result {
		if p.flags[id]&stale == 0 {
			out = append(out, id)
		}
	}
	return out, nil
}

func MergeBase(ctx context.Context, g Graph, a, b SHA, bounds Bounds) ([]SHA, Stats, error) {
	var stats Stats
	p := &painter{g: g, bounds: bounds, stats: &stats, nodes: map[SHA]Node{}}
	if a == b {
		if _, err := p.node(ctx, a); err != nil {
			return nil, stats, err
		}
		stats.Commits = len(p.nodes)
		return []SHA{a}, stats, nil
	}
	cands, err := p.paint(ctx, []SHA{a}, []SHA{b})
	stats.Commits = len(p.nodes)
	if err != nil {
		return nil, stats, err
	}
	if len(cands) > 1 {
		redundant := map[SHA]bool{}
		for _, c := range cands {
			if redundant[c] {
				continue
			}
			var others []SHA
			for _, o := range cands {
				if o != c {
					others = append(others, o)
				}
			}
			_, err := p.paint(ctx, []SHA{c}, others)
			stats.Commits = len(p.nodes)
			if err != nil {
				return nil, stats, err
			}
			if p.flags[c]&paintB != 0 {
				redundant[c] = true
			}
			for _, o := range others {
				if p.flags[o]&paintA != 0 {
					redundant[o] = true
				}
			}
		}
		cands = slices.DeleteFunc(cands, func(c SHA) bool { return redundant[c] })
	}
	if cands == nil {
		cands = []SHA{}
	}
	slices.SortFunc(cands, func(x, y SHA) int { return slices.Compare(x[:], y[:]) })
	return cands, stats, nil
}
