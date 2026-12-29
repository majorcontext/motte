package server

import (
	"context"
	"sync"

	"golang.org/x/sync/semaphore"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const (
	// bulkShare is the part of the memory budget that bulk requests and large reservations hold together at most. The
	// rest serves the small reads and writes, which so never wait behind a sweep of a whole tree.
	bulkShare = store.MemoryBudget / 2
	// headShare is the most that the long blob streams hold together until each has sent its first blob. A file open can
	// wait for that blob, so it does not wait with the bulk requests, and a burst of streams still leaves memory to the
	// others.
	headShare = store.MemoryBudget / 4
	// smallHold is the largest reservation that does not count as bulk.
	smallHold = 128 << 20
	// smallBlobs is the most blobs of a batch that does not count as bulk.
	smallBlobs = 16

	// The shares of one caller, together less than the budget. callerBulk holds the largest reservation of a blob batch,
	// and callerSmall one of smallHold.
	callerSmall = smallHold
	callerBulk  = 176 << 20
	callerHeads = headShare / 2
)

// lane is the line in which a reservation waits.
type lane int

const (
	laneSmall lane = iota
	laneBulk
	// laneHead is that of a long blob stream before its first blob.
	laneHead
)

// memoryGate bounds the reservations of each caller, and those of all bulk requests together. A request passes the gate
// before it waits for the memory budget, because the budget serves its waiters in order: a caller with many requests,
// or a bulk request, in that line would stop the others behind it.
type memoryGate struct {
	bulk  *semaphore.Weighted
	heads *semaphore.Weighted

	callerSmall, callerBulk, callerHeads *ownerGate
}

func newMemoryGate() *memoryGate {
	return &memoryGate{
		bulk: semaphore.NewWeighted(bulkShare), heads: semaphore.NewWeighted(headShare),
		callerSmall: newOwnerGate(callerSmall), callerBulk: newOwnerGate(callerBulk), callerHeads: newOwnerGate(callerHeads),
	}
}

// enter waits for bytes of the share of caller, and then of the share of all callers when the lane has one. A larger
// reservation takes the whole share.
func (g *memoryGate) enter(ctx context.Context, caller string, l lane, bytes int64) (leave func(), err error) {
	own, all, most := g.callerSmall, (*semaphore.Weighted)(nil), int64(0)
	switch {
	case l == laneHead:
		own, all, most = g.callerHeads, g.heads, headShare
	case l == laneBulk || bytes > smallHold:
		own, all, most = g.callerBulk, g.bulk, bulkShare
	}
	mine, err := own.enter(ctx, caller, min(bytes, own.share))
	if err != nil || all == nil {
		return mine, err
	}
	n := min(bytes, most)
	if err := all.Acquire(ctx, n); err != nil {
		mine()
		return nil, err
	}
	return func() { all.Release(n); mine() }, nil
}

// tryGrow adds more bytes to a reservation of held bytes of caller when they are free now. The reservation stays in the
// line that its size gave it, so one that would become a bulk reservation cannot grow: it has to wait in that line.
func (g *memoryGate) tryGrow(caller string, held, more int64) (leave func(), ok bool) {
	total := held + more
	if total <= smallHold {
		return g.callerSmall.tryEnter(caller, more)
	}
	if held <= smallHold {
		return nil, false
	}
	mine, ok := g.callerBulk.tryEnter(caller, min(total, callerBulk)-min(held, callerBulk))
	if !ok {
		return nil, false
	}
	n := min(total, bulkShare) - min(held, bulkShare)
	if !tryAcquire(g.bulk, n) {
		mine()
		return nil, false
	}
	return func() { g.bulk.Release(n); mine() }, true
}

// places are the places of one kind of work, of which one caller holds at most half, because a request keeps its place
// while it waits for the memory share of its caller.
type places struct {
	all     chan struct{}
	callers *ownerGate
}

func newPlaces(n int) *places {
	return &places{all: make(chan struct{}, n), callers: newOwnerGate(int64(max(1, n/2)))}
}

func (p *places) enter(ctx context.Context, caller string) (leave func(), err error) {
	mine, err := p.callers.enter(ctx, caller, 1)
	if err != nil {
		return nil, err
	}
	select {
	case p.all <- struct{}{}:
		return func() { <-p.all; mine() }, nil
	case <-ctx.Done():
		mine()
		return nil, ctx.Err()
	}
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

func newOwnerGate(share int64) *ownerGate {
	return &ownerGate{share: share, uses: map[string]*ownerUse{}}
}

func (g *ownerGate) enter(ctx context.Context, owner string, n int64) (leave func(), err error) {
	u, gone := g.use(owner)
	if err := u.sem.Acquire(ctx, n); err != nil {
		gone()
		return nil, err
	}
	return func() { u.sem.Release(n); gone() }, nil
}

// tryEnter is enter for a part that is free now.
func (g *ownerGate) tryEnter(owner string, n int64) (leave func(), ok bool) {
	u, gone := g.use(owner)
	if !tryAcquire(u.sem, n) {
		gone()
		return nil, false
	}
	return func() { u.sem.Release(n); gone() }, true
}

// tryAcquire takes nothing without a look at the semaphore, which refuses also zero while a request waits.
func tryAcquire(sem *semaphore.Weighted, n int64) bool { return n == 0 || sem.TryAcquire(n) }

func (g *ownerGate) use(owner string) (u *ownerUse, gone func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if u = g.uses[owner]; u == nil {
		u = &ownerUse{sem: semaphore.NewWeighted(g.share)}
		g.uses[owner] = u
	}
	u.users++
	return u, func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if u.users--; u.users == 0 {
			delete(g.uses, owner)
		}
	}
}

type callerKey struct{}

// callerOf names who a request counts for. A credential that anyone can hold counts by what the server knows of it and
// not by what it says: a registered key, with the agent keys that it delegates to, or the person of a token. Only a
// grant of a configured key counts by the workspace, or without one the subject, that it names, because a control plane
// signs for many of them.
func callerOf(c grant.Claims, signer *meta.Actor) string {
	switch {
	case signer.Device != "" && signer.Class != meta.KeyNode:
		return "key:" + signer.Device
	case c.Kid == "":
		return "person:" + c.Subject
	case c.WS != "":
		return "ws:" + c.WS
	}
	return "for:" + c.Kid + ":" + c.Subject
}
