package ctl

import (
	"context"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

const opHeadsFresh = time.Second

// opHeadsCache holds the last op-heads answer that the daemon verified. A read that asks for a cached answer and that
// comes within opHeadsFresh of that answer takes no store call; any other read calls the store, so a client that never
// asks, such as the claim probe of an older shim, sees the store. Every change to the op heads that the daemon cannot see
// ends the entry: a failed swap, a rebind, and an answer of vcs_claim_lost.
type opHeadsCache struct {
	mu     sync.Mutex
	entry  *opHeadsEntry
	gen    uint64
	flight singleflight.Group
}

type opHeadsEntry struct {
	heads api.OpHeads
	at    time.Time
	epoch uint64
}

func (c *opHeadsCache) drop() {
	c.mu.Lock()
	c.gen++
	c.entry = nil
	c.mu.Unlock()
}

func (c *opHeadsCache) cached(epoch uint64, now time.Time) (api.OpHeads, uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e := c.entry; e != nil && e.epoch == epoch && now.Sub(e.at) <= opHeadsFresh {
		return e.heads, c.gen, true
	}
	return api.OpHeads{}, c.gen, false
}

type opHeadsRead struct {
	heads api.OpHeads
	at    time.Time
}

// remember keeps heads read at at, unless an entry-ending event came after gen was taken: that read may show
// a state that the event changed.
func (c *opHeadsCache) remember(h api.OpHeads, at time.Time, epoch, gen uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.gen == gen {
		c.entry = &opHeadsEntry{heads: h, at: at, epoch: epoch}
	}
}

// serve answers opheads: a read without heads, and a compare-and-swap on the generation expect with them. Cached reads
// that arrive together share one store call, but only reads that saw the same epoch and no event between them: a read
// that arrives after an event never takes the answer of a call that began before it.
func (c *opHeadsCache) serve(ctx context.Context, s store.OpHeadsStore, epoch uint64, rq request) any {
	if len(rq.Heads) > 0 {
		return c.swap(ctx, s, epoch, rq)
	}
	start := time.Now()
	h, gen, ok := c.cached(epoch, start)
	if ok && rq.Cached {
		tel.CallsFrom(ctx).Begin("store_op_heads_cached")()
		return opHeadsAnswer{h.Generation, nonNil(h.Heads)}
	}
	read := func() (api.OpHeads, error) {
		ctx, cancel := context.WithTimeout(ctx, store.OpHeadsBudget)
		defer cancel()
		h, err := s.OpHeads(ctx)
		if err == nil {
			c.remember(h, start, epoch, gen)
		}
		return h, err
	}
	var err error
	if !rq.Cached {
		h, err = read()
	} else {
		var v any
		v, err, _ = c.flight.Do(fmt.Sprintf("%d.%d", epoch, gen), func() (any, error) {
			h, err := read()
			return opHeadsRead{h, start}, err
		})
		if err == nil {
			r := v.(opHeadsRead)
			if start.Sub(r.at) > opHeadsFresh {
				h, err = read()
			} else {
				h = r.heads
			}
		}
	}
	if err != nil {
		return storeFail(err)
	}
	return opHeadsAnswer{h.Generation, nonNil(h.Heads)}
}

// swap stores its answer only when no other event came since it began. A swap whose answer comes late or out of order
// cannot tell which answer is newer, so it leaves no entry.
func (c *opHeadsCache) swap(ctx context.Context, s store.OpHeadsStore, epoch uint64, rq request) any {
	ctx, cancel := context.WithTimeout(ctx, store.OpHeadsBudget)
	defer cancel()
	c.mu.Lock()
	gen := c.gen
	c.mu.Unlock()
	start := time.Now()
	h, err := s.SwapOpHeads(ctx, rq.Expect, rq.Heads)
	if err != nil {
		c.drop()
		return storeFail(err)
	}
	c.mu.Lock()
	c.entry = nil
	if c.gen == gen {
		c.entry = &opHeadsEntry{heads: h, at: start, epoch: epoch}
	}
	c.gen++
	c.mu.Unlock()
	return opHeadsAnswer{h.Generation, nonNil(h.Heads)}
}

// begin returns the event count to pass to settled.
func (c *opHeadsCache) begin() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.gen
}

// settled records the heads that a small commit stored, as a swap does: only when no other event came since begin.
func (c *opHeadsCache) settled(gen uint64, h api.OpHeads, at time.Time, epoch uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entry = nil
	if c.gen == gen {
		c.entry = &opHeadsEntry{heads: h, at: at, epoch: epoch}
	}
	c.gen++
}
