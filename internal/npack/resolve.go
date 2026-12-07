package npack

import (
	"context"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/majorcontext/motte/internal/midx"
)

const (
	nodeBytes  = 148
	edgeBytes  = 24
	keyBytes   = 120
	slotBytes  = 48
	valueBytes = 64
	shardBytes = 320
	fileBytes  = 96
	baseBytes  = 4096
	sweepMin   = 1024
)

type Resolver struct {
	mu     sync.Mutex
	limit  int
	graphs map[*Pack]*Graph
	stored []*Graph
	nodes  map[midx.SHA]*node
	wait   map[midx.SHA][]midx.SHA
	next   *values
	owned  [256]bool
	count  int
	edges  int
	capw   int
	stale  int
	peakN  int
	peakK  int
	full   bool
	pub    atomic.Pointer[values]
}

type values [256]map[midx.SHA]uint32

type node struct {
	need int
	gen  uint32
	dead bool
	g    *Graph
	i    int
	kids []midx.SHA
}

func NewResolver(limit int) *Resolver {
	r := &Resolver{limit: limit, graphs: map[*Pack]*Graph{}}
	r.reset()
	r.pub.Store(&values{})
	return r
}

func (r *Resolver) reset() {
	r.nodes, r.wait, r.edges, r.stale, r.full = map[midx.SHA]*node{}, map[midx.SHA][]midx.SHA{}, 0, 0, false
	r.peakN, r.peakK, r.capw = 0, 0, 0
}

func (r *Resolver) Generation(oid midx.SHA) uint32 { return r.pub.Load()[oid[0]][oid] }

func (r *Resolver) Pending() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.nodes)
}

func (r *Resolver) Bytes() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	shards := 0
	for _, m := range r.pub.Load() {
		if m != nil {
			shards++
		}
	}
	return baseBytes + fileBytes*len(r.graphs) + shardBytes*shards + valueBytes*r.count +
		nodeBytes*len(r.nodes) + edgeBytes*r.capw + keyBytes*len(r.wait) +
		slotBytes*(r.peakN-len(r.nodes)+r.peakK-len(r.wait))
}

func (r *Resolver) Add(ctx context.Context, packs ...*Pack) error {
	loaded := make([]*Graph, len(packs))
	for i, p := range packs {
		g, err := p.Graph(ctx)
		if err != nil {
			return err
		}
		loaded[i] = g
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var gs []*Graph
	for i, p := range packs {
		if _, ok := r.graphs[p]; ok {
			continue
		}
		r.graphs[p] = loaded[i]
		if loaded[i] != nil {
			gs = append(gs, loaded[i])
			if loaded[i].anyGen() {
				r.stored = append(r.stored, loaded[i])
			}
		}
	}
	next := *r.pub.Load()
	r.next, r.owned = &next, [256]bool{}
	r.add(gs)
	r.publish()
	return nil
}

func (r *Resolver) Remove(packs ...*Pack) {
	r.mu.Lock()
	defer r.mu.Unlock()
	graphs := map[*Pack]*Graph{}
	var gs []*Graph
	for p, g := range r.graphs {
		if slices.Contains(packs, p) {
			continue
		}
		graphs[p] = g
		if g != nil {
			gs = append(gs, g)
		}
	}
	r.graphs = graphs
	r.stored = slices.DeleteFunc(slices.Clone(gs), func(g *Graph) bool { return !g.anyGen() })
	old := r.pub.Load()
	r.next, r.owned, r.count = &values{}, [256]bool{}, 0
	for _, g := range gs {
		for i := range g.n {
			oid := midx.SHA(g.oids[20*i : 20*i+20])
			if v := old[oid[0]][oid]; v != 0 && r.value(oid) == 0 {
				r.set(oid, v)
			}
		}
	}
	r.reset()
	r.add(gs)
	r.pub.Store(r.next)
	r.next = nil
}

func (r *Resolver) publish() {
	if slices.Contains(r.owned[:], true) {
		r.pub.Store(r.next)
	}
	r.next = nil
}

func (r *Resolver) value(oid midx.SHA) uint32 { return r.next[oid[0]][oid] }

func (r *Resolver) set(oid midx.SHA, v uint32) {
	s := oid[0]
	if !r.owned[s] {
		r.next[s], r.owned[s] = maps.Clone(r.next[s]), true
		if r.next[s] == nil {
			r.next[s] = map[midx.SHA]uint32{}
		}
	}
	r.next[s][oid] = v
	r.count++
}

func (r *Resolver) storedGen(oid midx.SHA, skip *Graph) uint32 {
	for _, g := range r.stored {
		if g == skip {
			continue
		}
		if i, ok := g.find(oid); ok && g.gen(i) != 0 {
			return g.gen(i)
		}
	}
	return 0
}

func (r *Resolver) known(oid midx.SHA) (uint32, bool) {
	if v := r.value(oid); v != 0 {
		return v, true
	}
	if v := r.storedGen(oid, nil); v != 0 {
		return v, true
	}
	_, ok := r.nodes[oid]
	return 0, ok
}

func (r *Resolver) add(gs []*Graph) {
	if r.full {
		return
	}
	var news []*node
	var ids, queue []midx.SHA
	for _, g := range gs {
		for i := range g.n {
			oid := midx.SHA(g.oids[20*i : 20*i+20])
			_, pending := r.nodes[oid]
			v := g.gen(i)
			if v == 0 {
				v = r.value(oid)
			}
			if v == 0 && !pending {
				if v = r.storedGen(oid, g); v != 0 {
					r.set(oid, v)
				}
			}
			switch {
			case v != 0 && pending:
				queue = r.settle(oid, v, queue)
			case v != 0:
				if kids, ok := r.wait[oid]; ok {
					delete(r.wait, oid)
					r.capw -= cap(kids)
					for _, k := range kids {
						queue = r.feed(k, v, queue)
					}
				}
			case !pending:
				if len(r.nodes) >= r.limit {
					r.reset()
					r.full = true
					return
				}
				n := &node{gen: 1, g: g, i: i}
				if kids, ok := r.wait[oid]; ok {
					delete(r.wait, oid)
					n.kids = kids
				}
				r.nodes[oid] = n
				r.peakN = max(r.peakN, len(r.nodes))
				news, ids = append(news, n), append(ids, oid)
			}
		}
	}
	for j, n := range news {
		if r.nodes[ids[j]] != n {
			continue
		}
		for _, p := range n.g.parents(n.i) {
			v, ok := r.known(p)
			switch {
			case ok && v != 0:
				if v >= math.MaxUint32-1 {
					n.dead = true
				}
				n.gen = max(n.gen, v+1)
				continue
			case ok:
				pn := r.nodes[p]
				c := cap(pn.kids)
				pn.kids = append(pn.kids, ids[j])
				r.capw += cap(pn.kids) - c
			default:
				c := cap(r.wait[p])
				r.wait[p] = append(r.wait[p], ids[j])
				r.capw += cap(r.wait[p]) - c
				r.peakK = max(r.peakK, len(r.wait))
			}
			n.need++
			r.edges++
		}
		if n.need == 0 && !n.dead {
			queue = append(queue, ids[j])
		}
	}
	for len(queue) > 0 {
		oid := queue[0]
		queue = queue[1:]
		if n := r.nodes[oid]; n != nil && n.need == 0 && !n.dead {
			queue = r.settle(oid, n.gen, queue)
		}
	}
	r.tidy()
}

func (r *Resolver) settle(oid midx.SHA, v uint32, queue []midx.SHA) []midx.SHA {
	n := r.nodes[oid]
	delete(r.nodes, oid)
	r.set(oid, v)
	r.stale += n.need
	for _, k := range n.kids {
		queue = r.feed(k, v, queue)
	}
	r.capw -= cap(n.kids)
	return queue
}

func (r *Resolver) feed(oid midx.SHA, v uint32, queue []midx.SHA) []midx.SHA {
	n := r.nodes[oid]
	if n == nil {
		r.edges--
		r.stale--
		return queue
	}
	if v >= math.MaxUint32-1 {
		n.dead = true
	}
	n.gen = max(n.gen, v+1)
	n.need--
	r.edges--
	if n.need == 0 && !n.dead {
		queue = append(queue, oid)
	}
	return queue
}

func (g *Graph) anyGen() bool {
	for i := range g.n {
		if g.gen(i) != 0 {
			return true
		}
	}
	return false
}

func (r *Resolver) tidy() {
	dead := r.stale + r.peakN - len(r.nodes) + r.peakK - len(r.wait)
	if dead <= sweepMin || dead <= r.edges-r.stale+len(r.nodes)+len(r.wait) {
		return
	}
	gone := func(k midx.SHA) bool { return r.nodes[k] == nil }
	wait := map[midx.SHA][]midx.SHA{}
	r.edges, r.capw = 0, 0
	for p, w := range r.wait {
		if w = slices.DeleteFunc(w, gone); len(w) > 0 {
			wait[p] = slices.Clone(w)
			r.edges, r.capw = r.edges+len(w), r.capw+cap(wait[p])
		}
	}
	nodes := make(map[midx.SHA]*node, len(r.nodes))
	for oid, n := range r.nodes {
		n.kids = slices.Clone(slices.DeleteFunc(n.kids, gone))
		r.edges += len(n.kids)
		r.capw += cap(n.kids)
		nodes[oid] = n
	}
	r.wait, r.nodes, r.stale, r.peakK, r.peakN = wait, nodes, 0, len(wait), len(nodes)
}
