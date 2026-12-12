package ctl

import (
	"bytes"
	"container/list"
	"context"
	"encoding/base64"
	"encoding/hex"
	"slices"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/protowire"

	"go.majorcontext.com/motte/internal/vfs/store"
)

const (
	opAheadDepth  = 16
	opAheadWidth  = 4
	opAheadWalks  = 2
	opAheadFan    = 8
	opAheadReads  = 64
	opAheadBudget = 10 * time.Second
	opAheadTTL    = 10 * time.Second
	opBufferBytes = 8 << 20
	opEntryCost   = 256
	opIDBytes     = 64
)

type opKey struct{ kind, id string }

type opEntry struct {
	k       opKey
	data    []byte
	expires time.Time
}

// opBuffer holds the objects that the read-ahead read, until one getop takes each of them or opAheadTTL passes. A hit
// skips the claim check that the store makes and can return an inline object that the bucket has since replaced, so an
// entry lives only a short time and answers one read. The list holds one element for each live entry, oldest first,
// in the order of expiry, which is not the order of the replies, and a read also checks the deadline of the entry that it asks for.
type opBuffer struct {
	mu   sync.Mutex
	gen  uint64
	m    map[opKey]*list.Element
	list list.List
	size int
}

func opCost(e *opEntry) int { return opEntryCost + len(e.k.kind) + len(e.k.id) + len(e.data) }

func (c *opBuffer) generation() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gen
}

// clear drops every entry and the fills that are in flight, which carry an older generation.
func (c *opBuffer) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gen++
	c.m = nil
	c.list.Init()
	c.size = 0
}

func (c *opBuffer) remove(el *list.Element) {
	c.size -= opCost(el.Value.(*opEntry))
	delete(c.m, el.Value.(*opEntry).k)
	c.list.Remove(el)
}

func (c *opBuffer) expire() {
	now := time.Now()
	for el := c.list.Front(); el != nil && !now.Before(el.Value.(*opEntry).expires); el = c.list.Front() {
		c.remove(el)
	}
}

func (c *opBuffer) has(k opKey) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expire()
	el, ok := c.m[k]
	if ok && !time.Now().Before(el.Value.(*opEntry).expires) {
		c.remove(el)
		return false
	}
	return ok
}

func (c *opBuffer) take(k opKey) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expire()
	el, ok := c.m[k]
	if !ok {
		return nil, false
	}
	e := el.Value.(*opEntry)
	c.remove(el)
	return e.data, time.Now().Before(e.expires)
}

func (c *opBuffer) add(gen uint64, k opKey, data []byte, started time.Time) {
	if len(data) > opBufferBytes/16 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if gen != c.gen {
		return
	}
	c.expire()
	if c.m == nil {
		c.m = map[opKey]*list.Element{}
	}
	if _, ok := c.m[k]; ok {
		return
	}
	e := &opEntry{k, data, started.Add(opAheadTTL)}
	at := c.list.Back()
	for at != nil && at.Value.(*opEntry).expires.After(e.expires) {
		at = at.Prev()
	}
	if at == nil {
		c.m[k] = c.list.PushFront(e)
	} else {
		c.m[k] = c.list.InsertAfter(e, at)
	}
	c.size += opCost(e)
	for c.size > opBufferBytes {
		c.remove(c.list.Front())
	}
}

// getOp answers getop. jj walks the op log one operation at a time and each step waits for a store round trip, so a read
// of an operation starts the read-ahead of its view and its ancestors.
func (s *Server) getOp(ctx context.Context, st store.OpObjectStore, rq request) any {
	gen := s.ops.generation()
	data, ok := s.ops.take(opKey{rq.Type, rq.SHA})
	if !ok {
		var err error
		if data, err = st.GetOp(ctx, rq.Type, rq.SHA); err != nil {
			return storeFail(err)
		}
	}
	if rq.Type == "operations" {
		s.opAhead(st, data, gen)
	}
	return dataAnswer{base64.StdEncoding.EncodeToString(data)}
}

func (s *Server) opAhead(st store.OpObjectStore, data []byte, gen uint64) {
	if s.opWalks.Add(1) > opAheadWalks {
		s.opWalks.Add(-1)
		return
	}
	level := s.opMissing(data)
	if len(level) == 0 {
		s.opWalks.Add(-1)
		return
	}
	s.opReads.Add(1)
	go func() {
		defer s.opReads.Done()
		defer s.opWalks.Add(-1)
		s.opWalk(st, level, gen)
	}()
}

// opWalk reads the keys of a level at once and the keys that their operations name as the next level. A failed read
// or an operation that does not parse ends only its branch.
func (s *Server) opWalk(st store.OpObjectStore, level []opKey, gen uint64) {
	ctx, cancel := context.WithTimeout(store.WithOpAheadOrigin(context.Background()), opAheadBudget)
	defer cancel()
	reads := 0
	for range opAheadDepth {
		if len(level) == 0 || ctx.Err() != nil {
			return
		}
		level = level[:min(len(level), opAheadReads-reads)]
		reads += len(level)
		var mu sync.Mutex
		var next []opKey
		var g errgroup.Group
		g.SetLimit(opAheadWidth)
		for _, k := range level {
			if ctx.Err() != nil {
				break
			}
			g.Go(func() error {
				if ctx.Err() != nil {
					return nil
				}
				started := time.Now()
				d, err := st.GetOp(ctx, k.kind, k.id)
				if err != nil {
					return nil
				}
				s.ops.add(gen, k, d, started)
				if k.kind == "operations" {
					m := s.opMissing(d)
					mu.Lock()
					next = append(next, m...)
					mu.Unlock()
				}
				return nil
			})
		}
		_ = g.Wait()
		level = dedupOps(next)
		level = level[:min(len(level), opAheadFan)]
	}
}

func dedupOps(ks []opKey) []opKey {
	seen := map[opKey]bool{}
	out := make([]opKey, 0, len(ks))
	for _, k := range ks {
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	return out
}

func (s *Server) opMissing(op []byte) []opKey {
	view, parents, ok := parseOp(op)
	if !ok {
		return nil
	}
	var out []opKey
	if k := (opKey{"views", view}); !s.ops.has(k) {
		out = append(out, k)
	}
	for _, p := range parents {
		if k := (opKey{"operations", p}); !isRootOp(p) && !s.ops.has(k) {
			out = append(out, k)
		}
	}
	return out[:min(len(out), opAheadFan)]
}

func isRootOp(id string) bool {
	for _, c := range id {
		if c != '0' {
			return false
		}
	}
	return true
}

// parseOp reads the view ID (field 1) and the parent IDs (field 2) of an operation of the simple op store. It reports
// false for bytes that are not such a message.
func parseOp(b []byte) (view string, parents []string, ok bool) {
	var raws [][]byte
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 || num == 0 {
			return "", nil, false
		}
		b = b[n:]
		if num != 1 && num != 2 {
			if n = protowire.ConsumeFieldValue(num, typ, b); n < 0 {
				return "", nil, false
			}
			b = b[n:]
			continue
		}
		if typ != protowire.BytesType {
			return "", nil, false
		}
		v, n := protowire.ConsumeBytes(b)
		if n < 0 || len(v) != opIDBytes {
			return "", nil, false
		}
		b = b[n:]
		if num == 2 {
			if len(raws) < opAheadFan && !slices.ContainsFunc(raws, func(r []byte) bool { return bytes.Equal(r, v) }) {
				raws = append(raws, v)
			}
			continue
		}
		if view != "" {
			return "", nil, false
		}
		view = hex.EncodeToString(v)
	}
	for _, r := range raws {
		parents = append(parents, hex.EncodeToString(r))
	}
	return view, parents, view != ""
}
