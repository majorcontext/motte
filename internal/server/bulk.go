package server

import (
	"context"
	"sync"

	"golang.org/x/sync/semaphore"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/store"
)

const (
	// bulkShare is the part of the memory budget that bulk requests and large reservations hold together at most. The
	// rest serves the small reads and writes, which so never wait behind a sweep of a whole tree.
	bulkShare = store.MemoryBudget / 2
	// bulkOwnerShare is the most of bulkShare that the bulk requests of one workspace hold together. It holds the
	// largest reservation of a blob batch.
	bulkOwnerShare = 176 << 20
	// headShare is the most that the long blob streams hold together until each has sent its first blob. A file open can
	// wait for that blob, so it does not wait with the bulk requests, and a burst of streams still leaves memory to the
	// others.
	headShare = store.MemoryBudget / 4
	// streamHead is the owner of such a hold. No other owner has this name.
	streamHead = "head"
	// smallHold is the largest reservation that does not count as bulk.
	smallHold = 128 << 20
	// smallBlobs is the most blobs of a batch that does not count as bulk.
	smallBlobs = 16
)

// bulkGate bounds the reservations of bulk requests, for each owner and together. A request passes the gate before it
// waits for the memory budget, because the budget serves its waiters in order: a bulk request in that line would stop
// the small ones behind it.
type bulkGate struct {
	all    *semaphore.Weighted
	heads  *semaphore.Weighted
	owners *ownerGate
}

// ownerGate bounds what each owner holds at one time.
type ownerGate struct {
	share int64
	mu    sync.Mutex
	uses  map[string]*ownerUse
}

type ownerUse struct {
	sem   *semaphore.Weighted
	users int
}

func newBulkGate() *bulkGate {
	return &bulkGate{all: semaphore.NewWeighted(bulkShare), heads: semaphore.NewWeighted(headShare), owners: newOwnerGate(bulkOwnerShare)}
}

func newOwnerGate(share int64) *ownerGate {
	return &ownerGate{share: share, uses: map[string]*ownerUse{}}
}

// enter waits for bytes of the share of owner and then of all. A request with no owner takes only the second.
func (g *bulkGate) enter(ctx context.Context, owner string, bytes int64) (leave func(), err error) {
	if owner == streamHead {
		n := min(bytes, headShare)
		return func() { g.heads.Release(n) }, g.heads.Acquire(ctx, n)
	}
	mine := func() {}
	if owner != "" {
		if mine, err = g.owners.enter(ctx, owner, min(bytes, bulkOwnerShare)); err != nil {
			return nil, err
		}
	}
	n := min(bytes, bulkShare)
	if err := g.all.Acquire(ctx, n); err != nil {
		mine()
		return nil, err
	}
	return func() { g.all.Release(n); mine() }, nil
}

func (g *ownerGate) enter(ctx context.Context, owner string, n int64) (func(), error) {
	g.mu.Lock()
	u := g.uses[owner]
	if u == nil {
		u = &ownerUse{sem: semaphore.NewWeighted(g.share)}
		g.uses[owner] = u
	}
	u.users++
	g.mu.Unlock()
	gone := func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if u.users--; u.users == 0 {
			delete(g.uses, owner)
		}
	}
	if err := u.sem.Acquire(ctx, n); err != nil {
		gone()
		return nil, err
	}
	return func() { u.sem.Release(n); gone() }, nil
}

// bulkOwner names who a bulk request works for: its workspace, or the key and the subject of a grant with none.
func bulkOwner(c grant.Claims) string {
	if c.WS != "" {
		return "ws:" + c.WS
	}
	return "key:" + c.Kid + ":" + c.Subject
}
