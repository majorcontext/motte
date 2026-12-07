package main

import (
	"container/list"
	"context"
	"encoding/binary"
	"hash/fnv"
	"io"
	"math"
	"sync"
	"time"

	"github.com/majorcontext/motte/internal/bucket"
)

type Model struct {
	Median    time.Duration
	P99       time.Duration
	BytesPerS float64
	InFlight  int
	Seed      uint64
}

var BucketModel = Model{Median: 20 * time.Millisecond, P99: 80 * time.Millisecond, BytesPerS: 100e6, InFlight: 64, Seed: 1}

func (m Model) delay(key string, off, n int64, sample, repeat uint64) time.Duration {
	h := fnv.New64a()
	var b [40]byte
	binary.LittleEndian.PutUint64(b[0:], m.Seed)
	binary.LittleEndian.PutUint64(b[8:], uint64(off))
	binary.LittleEndian.PutUint64(b[16:], uint64(n))
	binary.LittleEndian.PutUint64(b[24:], sample)
	binary.LittleEndian.PutUint64(b[32:], repeat)
	h.Write(b[:])
	io.WriteString(h, key)
	x := h.Sum64()
	u1 := (float64(x>>11) + 0.5) / (1 << 53)
	x = x*6364136223846793005 + 1442695040888963407
	u2 := (float64(x>>11) + 0.5) / (1 << 53)
	z := math.Sqrt(-2*math.Log(u1)) * math.Cos(2*math.Pi*u2)
	sigma := math.Log(float64(m.P99)/float64(m.Median)) / 2.3263
	first := time.Duration(float64(m.Median) * math.Exp(sigma*z))
	return first + time.Duration(float64(max(n, 0))/m.BytesPerS*float64(time.Second))
}

type reqID struct {
	key string
	off int64
}

type Probe struct {
	mu       sync.Mutex
	sample   uint64
	repeats  map[reqID]uint64
	gets     int64
	bytes    int64
	depth    int
	ends     []getEnd
	disabled bool
}

type getEnd struct {
	at    time.Time
	depth int
}

func (p *Probe) Reset(sample uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sample, p.repeats, p.gets, p.bytes, p.depth, p.ends = sample, map[reqID]uint64{}, 0, 0, 0, p.ends[:0]
}

func (p *Probe) Counts() (gets, bytes int64, depth int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.gets, p.bytes, p.depth
}

func (p *Probe) Off(off bool) {
	p.mu.Lock()
	p.disabled = off
	p.mu.Unlock()
}

type SimBucket struct {
	bucket.Store
	Model Model
	Probe *Probe
	slots chan struct{}
}

func NewSimBucket(inner bucket.Store, m Model) *SimBucket {
	return &SimBucket{Store: inner, Model: m, Probe: &Probe{}, slots: make(chan struct{}, m.InFlight)}
}

func (s *SimBucket) do(ctx context.Context, key string, off int64, read func() ([]byte, error)) ([]byte, error) {
	p := s.Probe
	p.mu.Lock()
	if p.disabled {
		p.mu.Unlock()
		return read()
	}
	start := time.Now()
	depth := 1
	for _, e := range p.ends {
		if !e.at.After(start) && e.depth+1 > depth {
			depth = e.depth + 1
		}
	}
	if p.repeats == nil {
		p.repeats = map[reqID]uint64{}
	}
	id := reqID{key, off}
	p.repeats[id]++
	sample, repeat := p.sample, p.repeats[id]
	p.mu.Unlock()
	select {
	case s.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	b, err := read()
	time.Sleep(s.Model.delay(key, off, int64(len(b)), sample, repeat))
	<-s.slots
	p.mu.Lock()
	defer p.mu.Unlock()
	p.gets++
	p.bytes += int64(len(b))
	p.depth = max(p.depth, depth)
	p.ends = append(p.ends, getEnd{at: time.Now(), depth: depth})
	return b, err
}

func (s *SimBucket) Get(ctx context.Context, key string) ([]byte, error) {
	return s.do(ctx, key, 0, func() ([]byte, error) { return s.Store.Get(ctx, key) })
}

func (s *SimBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return s.do(ctx, key, off, func() ([]byte, error) { return s.Store.GetRange(ctx, key, off, n) })
}

type KeySource struct {
	B     bucket.Store
	Key   string
	Len   int64
	Cache *RangeCache
}

func (k KeySource) Size() int64 { return k.Len }

func (k KeySource) ReadRange(ctx context.Context, off, n int64) ([]byte, error) {
	id := rangeID{k.Key, off, n}
	if b, ok := k.Cache.get(id); ok {
		return b, nil
	}
	b, err := k.B.GetRange(ctx, k.Key, off, n)
	if err == nil {
		k.Cache.put(id, b)
	}
	return b, err
}

type rangeID struct {
	key    string
	off, n int64
}

type RangeCache struct {
	mu     sync.Mutex
	budget int64
	bytes  int64
	order  *list.List
	items  map[rangeID]*list.Element
}

type rangeItem struct {
	id rangeID
	b  []byte
}

func NewRangeCache(budget int64) *RangeCache {
	return &RangeCache{budget: budget, order: list.New(), items: map[rangeID]*list.Element{}}
}

func (c *RangeCache) Bytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bytes
}

func (c *RangeCache) get(id rangeID) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[id]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(el)
	return el.Value.(*rangeItem).b, true
}

func (c *RangeCache) put(id rangeID, b []byte) {
	if c == nil || int64(len(b)) > c.budget/4 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.items[id]; ok {
		return
	}
	c.items[id] = c.order.PushFront(&rangeItem{id, b})
	c.bytes += int64(len(b))
	for c.bytes > c.budget {
		old := c.order.Remove(c.order.Back()).(*rangeItem)
		delete(c.items, old.id)
		c.bytes -= int64(len(old.b))
	}
}
