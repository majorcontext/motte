package trigram

import (
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/mtsx"
	"go.majorcontext.com/motte/search"
)

const (
	DefaultPostingCap = 64 << 20
	layerWindowFiles  = 512
	layerWindowBytes  = 1 << 20
	hiddenOverhead    = 64
	fetchFanOut       = 16
	readAheadBytes    = 1 << 20
)

// Charge of Index and Builder takes n bytes of a budget of the caller for n > 0, may refuse with an error, and gives
// back n bytes for n < 0; a nil Charge is no budget.
type Index struct {
	Store      Files
	Pub        Publisher
	Ref        string
	Charge     func(int64) error
	PostingCap int64
	Readers    *Readers
}

type ledger struct {
	mu     sync.Mutex
	charge func(int64) error
	held   int64
}

func (l *ledger) take(n int64) error {
	if n <= 0 {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.charge != nil {
		if err := l.charge(n); err != nil {
			return err
		}
	}
	l.held += n
	return nil
}

func (l *ledger) give(n int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	n = min(n, l.held)
	if n <= 0 {
		return
	}
	l.held -= n
	if l.charge != nil {
		_ = l.charge(-n)
	}
}

func (l *ledger) release() {
	l.mu.Lock()
	n := l.held
	l.mu.Unlock()
	l.give(n)
}

type readerAt struct {
	ctx   context.Context
	store Files
	key   string
	led   *ledger
	cache *Readers
}

func (r readerAt) ReadAt(p []byte, off int64) (int, error) {
	if r.cache.rangeOf(r.key, off, p) {
		return len(p), nil
	}
	if err := r.led.take(int64(len(p))); err != nil {
		return 0, err
	}
	defer r.led.give(int64(len(p)))
	b, err := r.store.GetRange(r.ctx, r.key, off, int64(len(p)))
	if err != nil {
		return 0, err
	}
	if len(b) == len(p) {
		r.cache.keepRange(r.key, off, b)
	}
	return copy(p, b), nil
}

func open(ctx context.Context, store Files, l Layer, led *ledger, cache *Readers) (*mtsx.Reader, error) {
	at := readerAt{ctx, store, l.Key, led, cache}
	key := cache.readerKey(l)
	if x := cache.get(key); x != nil {
		if err := led.take(x.Footprint()); err != nil {
			return nil, err
		}
		return x.With(at), nil
	}
	x, err := mtsx.OpenWithin(at, l.ID.Size, led.take)
	if err != nil {
		return nil, err
	}
	if x.Identity() != l.ID {
		return nil, fmt.Errorf("%w: layer %s is not the one that the state names", mtsx.ErrCorrupt, l.Key)
	}
	cache.put(key, x)
	return x, nil
}

func checkState(st State, maxHidden int) error {
	if len(st.Layers) == 0 {
		return fmt.Errorf("%w: a state with no layers", mtsx.ErrCorrupt)
	}
	hidden := 0
	for _, l := range st.Layers[1:] {
		hidden += l.Names
	}
	if len(st.Layers) > MergeAt+1 || hidden > maxHidden {
		return fmt.Errorf("%w: a state of %d layers that hide %d paths", mtsx.ErrCorrupt, len(st.Layers), hidden)
	}
	return nil
}

type query struct {
	ctx context.Context
	led *ledger
	cap int64
}

func (x *Index) Candidates(ctx context.Context, tree string, q *search.Query) (search.Stream, error) {
	st, err := x.Pub.Load(ctx, x.Ref)
	if err != nil {
		return nil, err
	}
	if st.Generation == 0 || st.Tree != tree {
		return nil, ErrNoIndex
	}
	return x.CandidatesOf(ctx, st, q)
}

func (x *Index) CandidatesOf(ctx context.Context, st State, q *search.Query) (search.Stream, error) {
	if st.Generation == 0 {
		return nil, ErrNoIndex
	}
	if err := checkState(st, MaxHidden); err != nil {
		return nil, err
	}
	led := &ledger{charge: x.Charge}
	ctx, cancel := context.WithCancel(ctx)
	ok := false
	defer func() {
		if !ok {
			cancel()
			led.release()
		}
	}()
	qr := query{ctx: ctx, led: led, cap: x.PostingCap}
	if qr.cap <= 0 {
		qr.cap = DefaultPostingCap
	}
	readers := make([]*mtsx.Reader, len(st.Layers))
	var err error
	for i, l := range st.Layers {
		if readers[i], err = open(ctx, x.Store, l, led, x.Readers); err != nil {
			return nil, err
		}
	}
	top, err := qr.named(readers[1:])
	if err != nil {
		return nil, err
	}
	if err := led.take(search.WindowBytes); err != nil {
		return nil, err
	}
	var streams []search.Stream
	wg := &sync.WaitGroup{}
	for i := len(readers) - 1; i >= 0; i-- {
		set, err := qr.candidates(readers[i], q.Plan())
		if err != nil {
			return nil, err
		}
		if err := led.take(mtsx.MaxBlock + layerWindowBytes + readAheadBytes); err != nil {
			return nil, err
		}
		streams = append(streams, &layerStream{r: readers[i], set: set, layer: i, top: top, q: q, wg: wg})
	}
	ok = true
	return &closing{Stream: search.Merge(streams...), streams: streams, led: led, cancel: cancel, wg: wg}, nil
}

type closing struct {
	search.Stream
	streams []search.Stream
	led     *ledger
	cancel  context.CancelFunc
	wg      *sync.WaitGroup
}

func (c *closing) Close() {
	c.Stream.Close()
	c.cancel()
	c.wg.Wait()
	for _, s := range c.streams {
		*s.(*layerStream) = layerStream{}
	}
	c.streams = nil
	c.led.release()
}

func (qr query) named(rs []*mtsx.Reader) (map[string]int, error) {
	top := map[string]int{}
	add := func(p string, layer int) error {
		if _, ok := top[p]; !ok {
			if err := qr.led.take(int64(len(p)) + hiddenOverhead); err != nil {
				return err
			}
		}
		top[p] = layer
		return nil
	}
	if err := qr.led.take(mtsx.MaxBlock); err != nil {
		return nil, err
	}
	defer qr.led.give(mtsx.MaxBlock)
	for i, r := range rs {
		for b := range r.DocBlocks() {
			docs, err := r.DocBlock(b)
			if err != nil {
				return nil, err
			}
			for _, d := range docs {
				if err := add(d.Path, i+1); err != nil {
					return nil, err
				}
			}
		}
		for b := range r.TombBlocks() {
			paths, err := r.TombBlock(b)
			if err != nil {
				return nil, err
			}
			for _, p := range paths {
				if err := add(p, i+1); err != nil {
					return nil, err
				}
			}
		}
	}
	return top, nil
}

type idSet struct {
	all bool
	n   int
	ids []uint32
}

func (qr query) alloc(n int) ([]uint32, error) {
	if err := qr.led.take(int64(n) * 4); err != nil {
		return nil, err
	}
	return make([]uint32, 0, n), nil
}

func (qr query) free(s []uint32) { qr.led.give(int64(cap(s)) * 4) }

func collect(p *search.Plan, out map[uint32]bool) {
	for _, t := range p.Trigrams {
		out[t] = true
	}
	for _, s := range p.Sub {
		collect(s, out)
	}
}

func (qr query) candidates(r *mtsx.Reader, plan *search.Plan) (idSet, error) {
	need := map[uint32]bool{}
	collect(plan, need)
	type sized struct {
		t       uint32
		n, size int
	}
	var ts []sized
	var total int64
	for t := range need {
		n, size, ok := r.Lookup(t)
		if !ok {
			n, size = 0, 0
		}
		ts = append(ts, sized{t, n, size})
		total += int64(n) * 4
	}
	slices.SortFunc(ts, func(a, b sized) int { return b.n - a.n })
	dropped := map[uint32]bool{}
	for _, s := range ts {
		if total <= qr.cap {
			break
		}
		dropped[s.t] = true
		total -= int64(s.n) * 4
	}
	lists := map[uint32][]uint32{}
	defer func() {
		for _, l := range lists {
			qr.free(l)
		}
	}()
	var fetch []sized
	for _, s := range ts {
		if !dropped[s.t] && s.n > 0 {
			fetch = append(fetch, s)
		}
	}
	got := make([][]uint32, len(fetch))
	g := errgroup.Group{}
	g.SetLimit(fetchFanOut)
	for i, s := range fetch {
		g.Go(func() error {
			if err := qr.led.take(int64(s.n)*4 + int64(s.size)); err != nil {
				return err
			}
			l, err := r.Postings(s.t)
			qr.led.give(int64(s.size))
			if err != nil {
				qr.led.give(int64(s.n) * 4)
				return err
			}
			got[i] = l
			return nil
		})
	}
	err := g.Wait()
	for i, s := range fetch {
		if got[i] != nil {
			lists[s.t] = got[i]
		}
	}
	if err != nil {
		return idSet{}, err
	}
	res, err := qr.eval(plan, lists, dropped)
	if err != nil {
		return idSet{}, err
	}
	if res.all {
		qr.free(res.ids)
		return idSet{all: true, n: r.Docs()}, nil
	}
	for _, k := range []uint32{mtsx.KeyUnsearched, mtsx.KeyRefused} {
		n, size, ok := r.Lookup(k)
		if !ok {
			continue
		}
		if err := qr.led.take(int64(n)*4 + int64(size)); err != nil {
			qr.free(res.ids)
			return idSet{}, err
		}
		l, err := r.Postings(k)
		qr.led.give(int64(size))
		if err != nil {
			qr.free(res.ids)
			qr.led.give(int64(n) * 4)
			return idSet{}, err
		}
		u, err := qr.union(res.ids, l)
		qr.free(res.ids)
		qr.led.give(int64(n) * 4)
		if err != nil {
			return idSet{}, err
		}
		res.ids = u
	}
	return res, nil
}

func (qr query) eval(p *search.Plan, lists map[uint32][]uint32, dropped map[uint32]bool) (idSet, error) {
	switch p.Op {
	case search.OpAll:
		return idSet{all: true}, nil
	case search.OpNone:
		return idSet{}, nil
	}
	and := p.Op == search.OpAnd
	var cur []uint32
	have := false
	fail := func(err error) (idSet, error) {
		if have {
			qr.free(cur)
		}
		return idSet{}, err
	}
	combine := func(s idSet, owned bool) error {
		if err := qr.ctx.Err(); err != nil {
			if owned {
				qr.free(s.ids)
			}
			return err
		}
		switch {
		case s.all && and:
			return nil
		case s.all:
			if have {
				qr.free(cur)
			}
			cur, have = nil, false
			return errAll
		case !have:
			if owned {
				cur = s.ids
			} else {
				c, err := qr.alloc(len(s.ids))
				if err != nil {
					return err
				}
				cur = append(c, s.ids...)
			}
			have = true
			return nil
		}
		var next []uint32
		var err error
		if and {
			next, err = qr.intersect(cur, s.ids)
		} else {
			next, err = qr.union(cur, s.ids)
		}
		if owned {
			qr.free(s.ids)
		}
		if err != nil {
			return err
		}
		qr.free(cur)
		cur = next
		return nil
	}
	for _, t := range p.Trigrams {
		s := idSet{ids: lists[t]}
		if dropped[t] {
			s = idSet{all: true}
		}
		if err := combine(s, false); err == errAll {
			return idSet{all: true}, nil
		} else if err != nil {
			return fail(err)
		}
	}
	for _, sub := range p.Sub {
		s, err := qr.eval(sub, lists, dropped)
		if err != nil {
			return fail(err)
		}
		if err := combine(s, true); err == errAll {
			return idSet{all: true}, nil
		} else if err != nil {
			return fail(err)
		}
	}
	if !have {
		return idSet{all: and}, nil
	}
	return idSet{ids: cur}, nil
}

var errAll = fmt.Errorf("trigram: all documents")

func (qr query) intersect(a, b []uint32) ([]uint32, error) {
	o, err := qr.alloc(min(len(a), len(b)))
	if err != nil {
		return nil, err
	}
	for i, j := 0, 0; i < len(a) && j < len(b); {
		switch {
		case a[i] == b[j]:
			o = append(o, a[i])
			i, j = i+1, j+1
		case a[i] < b[j]:
			i++
		default:
			j++
		}
	}
	return o, nil
}

func (qr query) union(a, b []uint32) ([]uint32, error) {
	o, err := qr.alloc(len(a) + len(b))
	if err != nil {
		return nil, err
	}
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		switch {
		case j >= len(b) || (i < len(a) && a[i] < b[j]):
			o = append(o, a[i])
			i++
		case i >= len(a) || b[j] < a[i]:
			o = append(o, b[j])
			j++
		default:
			o = append(o, a[i])
			i, j = i+1, j+1
		}
	}
	return o, nil
}

type layerStream struct {
	r          *mtsx.Reader
	set        idSet
	pos        int
	layer      int
	top        map[string]int
	q          *search.Query
	block      int
	docs       []mtsx.Doc
	ahead      map[int]*pending
	wg         *sync.WaitGroup
	out        []search.Candidate
	aheadBytes int64
	sought     bool
}

func (s *layerStream) Close() {}

func (s *layerStream) next() (uint32, bool) {
	if s.set.all {
		return uint32(s.pos), s.pos < s.set.n
	}
	if s.pos < len(s.set.ids) {
		return s.set.ids[s.pos], true
	}
	return 0, false
}

type pending struct {
	done chan struct{}
	raw  []byte
	err  error
	n    int64
}

func (s *layerStream) prefetch() {
	last := -1
	for i := s.pos; len(s.ahead) < fetchFanOut && i < s.pos+fetchFanOut*mtsx.BlockEntries; i++ {
		var id int
		if s.set.all {
			if i >= s.set.n {
				return
			}
			id = i
		} else {
			if i >= len(s.set.ids) {
				return
			}
			id = int(s.set.ids[i])
		}
		b := id / mtsx.BlockEntries
		if b == last || (s.docs != nil && b == s.block) {
			continue
		}
		last = b
		if _, ok := s.ahead[b]; ok {
			continue
		}
		n := s.r.DocBlockSize(b)
		if s.aheadBytes+n > readAheadBytes {
			return
		}
		if s.ahead == nil {
			s.ahead = make(map[int]*pending, fetchFanOut)
		}
		p := &pending{done: make(chan struct{}), n: n}
		s.ahead[b] = p
		s.aheadBytes += n
		r := s.r
		s.wg.Go(func() {
			defer close(p.done)
			p.raw, p.err = r.DocBlockRaw(b)
		})
	}
}

func (s *layerStream) load(b int) error {
	s.prefetch()
	var docs []mtsx.Doc
	var err error
	if p, ok := s.ahead[b]; ok {
		<-p.done
		delete(s.ahead, b)
		s.aheadBytes -= p.n
		if p.err != nil {
			return p.err
		}
		docs, err = s.r.ParseDocBlock(b, p.raw)
	} else {
		docs, err = s.r.DocBlock(b)
	}
	if err != nil {
		return err
	}
	s.docs, s.block = docs, b
	return nil
}

func (s *layerStream) seek(after string) error {
	b := s.r.DocBlockOf(after)
	s.skipTo(b * mtsx.BlockEntries)
	if id, ok := s.next(); !ok || int(id)/mtsx.BlockEntries != b {
		return nil
	}
	if err := s.load(b); err != nil {
		return err
	}
	k, _ := slices.BinarySearchFunc(s.docs, after, func(d mtsx.Doc, p string) int { return strings.Compare(d.Path, p) })
	if k < len(s.docs) && s.docs[k].Path == after {
		k++
	}
	s.skipTo(b*mtsx.BlockEntries + k)
	return nil
}

func (s *layerStream) skipTo(id int) {
	if s.set.all {
		s.pos = max(s.pos, id)
		return
	}
	i, _ := slices.BinarySearch(s.set.ids, uint32(id))
	s.pos = max(s.pos, i)
}

func (s *layerStream) Next(ctx context.Context) ([]search.Candidate, error) {
	if !s.sought {
		s.sought = true
		if after := s.q.After(); after != "" {
			if err := s.seek(after); err != nil {
				return nil, err
			}
		}
	}
	s.out = s.out[:0]
	size := 0
	for len(s.out) < layerWindowFiles {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id, ok := s.next()
		if !ok {
			break
		}
		b := int(id) / mtsx.BlockEntries
		if s.docs == nil || s.block != b {
			if err := s.load(b); err != nil {
				return nil, err
			}
		}
		k := int(id) % mtsx.BlockEntries
		if k >= len(s.docs) {
			return nil, fmt.Errorf("%w: document %d past its block", mtsx.ErrCorrupt, id)
		}
		d := s.docs[k]
		if t, hidden := s.top[d.Path]; (hidden && t > s.layer) || !s.q.Wants(d.Path) {
			s.pos++
			continue
		}
		c := search.Candidate{Entry: search.Entry{Path: d.Path, Blob: hex.EncodeToString(d.Blob[:]), Size: int64(d.Size)}, Unsearched: d.Unsearched}
		if size+search.WindowCost(c) > layerWindowBytes {
			break
		}
		size += search.WindowCost(c)
		s.out = append(s.out, c)
		s.pos++
	}
	return s.out, nil
}
