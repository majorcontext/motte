package npack

import (
	"bytes"
	"context"
	"errors"
	"math"
	"slices"
	"sort"
	"sync"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
)

const (
	graphHeader = 16
	graphRecord = 40
	MaxParents  = 64
	noParent    = math.MaxUint32
	lastEdge    = 1 << 31
	zstdBit     = 1 << 31
	locationsID = 1
	locationRow = 16
	omittedID   = 2
)

type location struct {
	off     uint64
	stored  uint32
	logical uint32
}

var ErrNotCommit = errors.New("npack: the object is not a commit that a walk can read")

type Graph struct {
	n, m    int
	oids    []byte
	recs    []byte
	ext     []byte
	edges   []byte
	locs    []byte
	locsBad bool
	omit    []byte
	omitOK  bool
	omitBad bool
	tail    int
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
	return buildGraphWith(cs, nil, nil, outside)
}

type byName struct {
	cs   []midx.Commit
	locs []location
}

func (s byName) Len() int           { return len(s.cs) }
func (s byName) Less(i, j int) bool { return bytes.Compare(s.cs[i].SHA[:], s.cs[j].SHA[:]) < 0 }
func (s byName) Swap(i, j int) {
	s.cs[i], s.cs[j] = s.cs[j], s.cs[i]
	if s.locs != nil {
		s.locs[i], s.locs[j] = s.locs[j], s.locs[i]
	}
}

func buildGraphWith(cs []midx.Commit, locs []location, omitted []gitpack.SHA, outside func(gitpack.SHA) uint32) []byte {
	if len(locs) != len(cs) {
		locs = nil
	}
	omitted = slices.Clone(omitted)
	slices.SortFunc(omitted, func(a, b gitpack.SHA) int { return bytes.Compare(a[:], b[:]) })
	omitted = slices.Compact(omitted)
	sort.Sort(byName{cs, locs})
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
	out := make([]byte, graphHeader, graphHeader+len(oids)+len(recs)+20*len(ext)+4*len(edges)+8+locationRow*len(locs)+12+20*len(omitted)+32)
	le.PutUint32(out[0:], uint32(len(cs)))
	le.PutUint32(out[4:], uint32(len(ext)))
	le.PutUint32(out[8:], uint32(len(edges)))
	if locs != nil {
		le.PutUint32(out[12:], 2)
	}
	out = append(out, oids...)
	out = append(out, recs...)
	for _, p := range ext {
		out = append(out, p[:]...)
	}
	for _, v := range edges {
		out = le.AppendUint32(out, v)
	}
	if locs != nil {
		out = le.AppendUint32(le.AppendUint32(out, locationsID), uint32(locationRow*len(locs)))
		for _, l := range locs {
			out = le.AppendUint32(le.AppendUint32(le.AppendUint64(out, l.off), l.stored), l.logical)
		}
		out = le.AppendUint32(le.AppendUint32(out, omittedID), uint32(4+20*len(omitted)))
		out = le.AppendUint32(out, uint32(len(omitted)))
		for _, o := range omitted {
			out = append(out, o[:]...)
		}
	}
	sum := sum256(out)
	return append(out, sum[:]...)
}

func parseGraph(b []byte) (*Graph, error) { return parseGraphAt(b, 0, false) }

func parseGraphIn(b []byte, recEnd uint64) (*Graph, error) { return parseGraphAt(b, recEnd, true) }

func parseGraphAt(b []byte, recEnd uint64, locate bool) (*Graph, error) {
	if len(b) < graphHeader+32 || sum256(b[:len(b)-32]) != [32]byte(b[len(b)-32:]) {
		return nil, ErrCorrupt
	}
	n, m, e, x := uint64(le.Uint32(b)), uint64(le.Uint32(b[4:])), uint64(le.Uint32(b[8:])), le.Uint32(b[12:])
	end := graphHeader + n*(20+graphRecord) + m*20 + e*4
	if n == 0 || n+m >= lastEdge || end > uint64(len(b)-32) || !extensions(b[end:len(b)-32], x) {
		return nil, ErrCorrupt
	}
	g := &Graph{n: int(n), m: int(m), tail: len(b) - 32 - int(end)}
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
	if d, ok := extension(b[end:len(b)-32], x, omittedID); ok {
		if validOmitted(d, g.oids) {
			g.omit, g.omitOK = d[4:], true
		} else {
			g.omitBad = true
		}
	}
	if locate {
		if d, ok := extension(b[end:len(b)-32], x, locationsID); ok {
			g.locs, g.locsBad = d, !validLocations(d, g.n, recEnd)
			if g.locsBad {
				g.locs = nil
			}
		}
	}
	return g, nil
}

func extension(b []byte, count uint32, want uint64) ([]byte, bool) {
	for range count {
		id, n := uint64(le.Uint32(b)), uint64(le.Uint32(b[4:]))
		if id == want {
			return b[8 : 8+n], true
		}
		b = b[8+n:]
	}
	return nil, false
}

func validLocations(d []byte, n int, end uint64) bool {
	if uint64(len(d)) != locationRow*uint64(n) {
		return false
	}
	for i := range n {
		if e := rowEntry(d[locationRow*i:]); e.Stored == 0 || checkEntry(e, end) != nil {
			return false
		}
	}
	return true
}

func validOmitted(d, oids []byte) bool {
	if len(d) < 4 || uint64(len(d)) != 4+20*uint64(le.Uint32(d)) {
		return false
	}
	return ascending(d[4:]) && disjoint(d[4:], oids)
}

func rowEntry(r []byte) Entry {
	stored := le.Uint32(r[8:])
	e := Entry{Offset: le.Uint64(r), Stored: uint64(stored &^ zstdBit), Logical: uint64(le.Uint32(r[12:])), Kind: gitpack.Commit, Rep: Raw, Located: true}
	if stored&zstdBit != 0 {
		e.Rep = Zstd
	}
	return e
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

func (g *Graph) Bytes() int {
	return len(g.oids) + len(g.recs) + len(g.ext) + len(g.edges) + g.tail
}

func (g *Graph) LocationsDamaged() bool { return g.locsBad }

func (g *Graph) OmittedDamaged() bool { return g.omitBad }

func (g *Graph) HasLocations() bool { return g.locs != nil }

// Absent reports that the file holds no commit of that name: the graph lists the commits that it omits, and the
// name is in neither. It says nothing of an object of another type.
func (g *Graph) Absent(oid gitpack.SHA) bool {
	if !g.omitOK {
		return false
	}
	_, in := g.find(midx.SHA(oid))
	return !in && !g.Omitted(oid)
}

func (g *Graph) Omitted(oid gitpack.SHA) bool {
	n := len(g.omit) / 20
	i := sort.Search(n, func(i int) bool { return bytes.Compare(g.omit[20*i:20*i+20], oid[:]) >= 0 })
	return i < n && bytes.Equal(g.omit[20*i:20*i+20], oid[:])
}

// Locate gives an entry with no record sum: only DecodeLocated and LocatedBody may read it.
func (g *Graph) Locate(oid gitpack.SHA) (Entry, bool) {
	if g.locs == nil {
		return Entry{}, false
	}
	i, ok := g.find(midx.SHA(oid))
	if !ok {
		return Entry{}, false
	}
	e := rowEntry(g.locs[locationRow*i:])
	e.OID = oid
	return e, true
}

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
