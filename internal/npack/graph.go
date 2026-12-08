package npack

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"sort"
	"sync"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/midx"
)

const (
	graphHeader = 16
	graphRecord = 40
	MaxParents  = 64
	noParent    = math.MaxUint32
	lastEdge    = 1 << 31
)

var ErrNotCommit = errors.New("npack: the object is not a commit that a walk can read")

type Graph struct {
	n, m  int
	oids  []byte
	recs  []byte
	ext   []byte
	edges []byte
}

type held[T any] struct {
	mu      sync.Mutex
	v       *T
	loading chan struct{}
}

func (h *held[T]) peek() *T {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.v
}

func (h *held[T]) get(ctx context.Context, load func(context.Context) (*T, error)) (*T, error) {
	for {
		h.mu.Lock()
		v, wait := h.v, h.loading
		if v == nil && wait == nil {
			h.loading = make(chan struct{})
		}
		h.mu.Unlock()
		if v != nil {
			return v, nil
		}
		if wait == nil {
			v, err := load(ctx)
			h.mu.Lock()
			h.v = v
			close(h.loading)
			h.loading = nil
			h.mu.Unlock()
			return v, err
		}
		select {
		case <-wait:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func generations(cs []midx.Commit, at map[midx.SHA]int, outside func(gitpack.SHA) uint32, parents int) []uint32 {
	gen := make([]uint32, len(cs))
	state := make([]uint8, len(cs))
	stack := make([]int, 0, len(cs)+parents)
	for root := range cs {
		stack = append(stack[:0], root)
		for len(stack) > 0 {
			i := stack[len(stack)-1]
			if state[i] == 0 {
				state[i] = 1
				for _, p := range cs[i].Parents {
					if j, ok := at[p]; ok && state[j] == 0 {
						stack = append(stack, j)
					}
				}
				continue
			}
			stack = stack[:len(stack)-1]
			if state[i] == 2 {
				continue
			}
			state[i] = 2
			g := uint32(1)
			for _, p := range cs[i].Parents {
				pg := uint32(0)
				if j, ok := at[p]; ok {
					pg = gen[j]
				} else if outside != nil {
					pg = outside(gitpack.SHA(p))
				}
				if pg == 0 || pg >= math.MaxUint32-1 {
					g = 0
					break
				}
				g = max(g, pg+1)
			}
			gen[i] = g
		}
	}
	return gen
}

func buildGraph(cs []midx.Commit, outside func(gitpack.SHA) uint32) []byte {
	slices.SortFunc(cs, func(a, b midx.Commit) int { return bytes.Compare(a.SHA[:], b.SHA[:]) })
	at := make(map[midx.SHA]int, len(cs))
	for i, c := range cs {
		at[c.SHA] = i
	}
	parents := 0
	for _, c := range cs {
		parents += len(c.Parents)
	}
	ext := make([]midx.SHA, 0, parents)
	for _, c := range cs {
		for _, p := range c.Parents {
			if _, ok := at[p]; !ok {
				ext = append(ext, p)
			}
		}
	}
	slices.SortFunc(ext, func(a, b midx.SHA) int { return bytes.Compare(a[:], b[:]) })
	ext = slices.Compact(ext)
	if uint64(len(cs))+uint64(len(ext)) >= lastEdge {
		return nil
	}
	ref := func(p midx.SHA) uint32 {
		if i, ok := at[p]; ok {
			return uint32(i)
		}
		j, _ := slices.BinarySearchFunc(ext, p, func(a, b midx.SHA) int { return bytes.Compare(a[:], b[:]) })
		return uint32(len(cs) + j)
	}
	gen := generations(cs, at, outside, parents)
	edges := make([]uint32, 0, parents)
	recs := make([]byte, graphRecord*len(cs))
	oids := make([]byte, 0, 20*len(cs))
	for i, c := range cs {
		oids = append(oids, c.SHA[:]...)
		r := recs[graphRecord*i:]
		copy(r, c.Tree[:])
		le.PutUint64(r[20:], uint64(c.Time))
		le.PutUint32(r[28:], gen[i])
		p1, p2 := uint32(noParent), uint32(noParent)
		switch len(c.Parents) {
		case 0:
		case 1:
			p1 = ref(c.Parents[0])
		case 2:
			p1, p2 = ref(c.Parents[0]), ref(c.Parents[1])
		default:
			p1, p2 = ref(c.Parents[0]), lastEdge|uint32(len(edges))
			for k, p := range c.Parents[1:] {
				v := ref(p)
				if k == len(c.Parents)-2 {
					v |= lastEdge
				}
				edges = append(edges, v)
			}
		}
		le.PutUint32(r[32:], p1)
		le.PutUint32(r[36:], p2)
	}
	out := make([]byte, graphHeader, graphHeader+len(oids)+len(recs)+20*len(ext)+4*len(edges)+32)
	le.PutUint32(out[0:], uint32(len(cs)))
	le.PutUint32(out[4:], uint32(len(ext)))
	le.PutUint32(out[8:], uint32(len(edges)))
	out = append(out, oids...)
	out = append(out, recs...)
	for _, p := range ext {
		out = append(out, p[:]...)
	}
	for _, v := range edges {
		out = le.AppendUint32(out, v)
	}
	sum := sum256(out)
	return append(out, sum[:]...)
}

func parseGraph(b []byte) (*Graph, error) {
	if len(b) < graphHeader+32 || sum256(b[:len(b)-32]) != [32]byte(b[len(b)-32:]) {
		return nil, ErrCorrupt
	}
	n, m, e, x := uint64(le.Uint32(b)), uint64(le.Uint32(b[4:])), uint64(le.Uint32(b[8:])), le.Uint32(b[12:])
	end := graphHeader + n*(20+graphRecord) + m*20 + e*4
	if n == 0 || n+m >= lastEdge || end > uint64(len(b)-32) || !extensions(b[end:len(b)-32], x) {
		return nil, ErrCorrupt
	}
	g := &Graph{n: int(n), m: int(m)}
	at := uint64(graphHeader)
	g.oids, at = b[at:at+20*n], at+20*n
	g.recs, at = b[at:at+graphRecord*n], at+graphRecord*n
	g.ext, at = b[at:at+20*m], at+20*m
	g.edges = b[at : at+4*e]
	if !ascending(g.oids) || !ascending(g.ext) || !disjoint(g.oids, g.ext) {
		return nil, ErrCorrupt
	}
	used, refs := uint32(0), uint32(n+m)
	for i := range g.n {
		r := g.recs[graphRecord*i:]
		p1, p2 := le.Uint32(r[32:]), le.Uint32(r[36:])
		switch {
		case p1 == noParent:
			if p2 != noParent {
				return nil, ErrCorrupt
			}
		case p1 >= refs:
			return nil, ErrCorrupt
		case p2 == noParent || p2 < refs:
		case p2&lastEdge == 0 || p2&^lastEdge != used:
			return nil, ErrCorrupt
		default:
			for k := 2; ; k++ {
				if k > MaxParents || uint64(used) >= e {
					return nil, ErrCorrupt
				}
				v := le.Uint32(g.edges[4*used:])
				used++
				if v&^lastEdge >= refs {
					return nil, ErrCorrupt
				}
				if v&lastEdge != 0 {
					if k < 3 {
						return nil, ErrCorrupt
					}
					break
				}
			}
		}
	}
	if uint64(used) != e {
		return nil, ErrCorrupt
	}
	return g, nil
}

func extensions(b []byte, count uint32) bool {
	last := uint64(0)
	for range count {
		if len(b) < 8 {
			return false
		}
		id, n := uint64(le.Uint32(b)), uint64(le.Uint32(b[4:]))
		if id <= last || n > uint64(len(b)-8) {
			return false
		}
		last, b = id, b[8+n:]
	}
	return len(b) == 0
}

func ascending(b []byte) bool {
	for i := 20; i < len(b); i += 20 {
		if bytes.Compare(b[i-20:i], b[i:i+20]) >= 0 {
			return false
		}
	}
	return true
}

func disjoint(a, b []byte) bool {
	for len(a) > 0 && len(b) > 0 {
		switch bytes.Compare(a[:20], b[:20]) {
		case 0:
			return false
		case -1:
			a = a[20:]
		default:
			b = b[20:]
		}
	}
	return true
}

func (g *Graph) Len() int { return g.n }

func (g *Graph) Bytes() int { return len(g.oids) + len(g.recs) + len(g.ext) + len(g.edges) }

func (g *Graph) find(oid midx.SHA) (int, bool) {
	i := sort.Search(g.n, func(i int) bool { return bytes.Compare(g.oids[20*i:20*i+20], oid[:]) >= 0 })
	return i, i < g.n && bytes.Equal(g.oids[20*i:20*i+20], oid[:])
}

func (g *Graph) gen(i int) uint32 { return le.Uint32(g.recs[graphRecord*i+28:]) }

func (g *Graph) Commit(oid gitpack.SHA) (midx.Commit, bool) {
	i, ok := g.find(oid)
	if !ok {
		return midx.Commit{}, false
	}
	r := g.recs[graphRecord*i:]
	c := midx.Commit{SHA: oid, Time: int64(le.Uint64(r[20:])), Gen: g.gen(i), Parents: g.parents(i)}
	copy(c.Tree[:], r)
	return c, true
}

func (g *Graph) parents(i int) []midx.SHA {
	r := g.recs[graphRecord*i:]
	p1, p2 := le.Uint32(r[32:]), le.Uint32(r[36:])
	if p1 == noParent {
		return nil
	}
	ps := []midx.SHA{g.ref(p1)}
	switch {
	case p2 == noParent:
	case p2&lastEdge == 0:
		ps = append(ps, g.ref(p2))
	default:
		for k := p2 &^ lastEdge; ; k++ {
			v := le.Uint32(g.edges[4*k:])
			ps = append(ps, g.ref(v&^lastEdge))
			if v&lastEdge != 0 {
				break
			}
		}
	}
	return ps
}

func (g *Graph) ref(v uint32) midx.SHA {
	if int(v) < g.n {
		return midx.SHA(g.oids[20*v : 20*v+20])
	}
	j := int(v) - g.n
	return midx.SHA(g.ext[20*j : 20*j+20])
}
