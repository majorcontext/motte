package store

import (
	"context"
	"sync"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
)

// DefaultTreeEntries is the entries that a tree cache holds: about 200 MiB.
const DefaultTreeEntries = 2 << 20

const maxCommitMemos = 1 << 16

// SharedTrees is the tree cache of a daemon. A tree and a commit are named by their hash, so every workspace of the
// node, whatever its repository, can use the same decoded tree.
var SharedTrees = NewTreeCache(DefaultTreeEntries)

type commitMemo struct {
	tree gitpack.SHA
	when time.Time
}

// TreeCache holds decoded trees and the tree of each commit that was asked for, in two generations of at most max/2
// entries each, except one tree that is larger: a tree that nothing used since the last rotation goes when the next
// rotation comes.
type TreeCache struct {
	mu      sync.Mutex
	max, n  int
	cur     map[gitpack.SHA]*Tree
	old     map[gitpack.SHA]*Tree
	wait    map[gitpack.SHA]chan struct{}
	commits map[gitpack.SHA]commitMemo
}

func NewTreeCache(max int) *TreeCache {
	return &TreeCache{max: max, cur: map[gitpack.SHA]*Tree{}, old: map[gitpack.SHA]*Tree{}, wait: map[gitpack.SHA]chan struct{}{}, commits: map[gitpack.SHA]commitMemo{}}
}

func (c *TreeCache) getLocked(sha gitpack.SHA) (*Tree, bool) {
	if t, ok := c.cur[sha]; ok {
		return t, true
	}
	if t, ok := c.old[sha]; ok {
		c.putLocked(t)
		return t, true
	}
	return nil, false
}

func (c *TreeCache) putLocked(t *Tree) {
	if _, ok := c.cur[t.SHA]; ok {
		return
	}
	w := len(t.Entries) + 1
	if c.n > 0 && c.n+w > c.max/2 {
		c.old, c.cur, c.n = c.cur, map[gitpack.SHA]*Tree{}, 0
	}
	c.cur[t.SHA] = t
	c.n += w
}

func (c *TreeCache) get(ctx context.Context, sha gitpack.SHA) (*Tree, bool) {
	timedLock(ctx, c.mu.TryLock, c.mu.Lock)
	defer c.mu.Unlock()
	return c.getLocked(sha)
}

func (c *TreeCache) put(t *Tree) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.putLocked(t)
}

func (c *TreeCache) claim(ctx context.Context, sha gitpack.SHA) (*Tree, <-chan struct{}) {
	timedLock(ctx, c.mu.TryLock, c.mu.Lock)
	defer c.mu.Unlock()
	if t, ok := c.getLocked(sha); ok {
		return t, nil
	}
	if ch, ok := c.wait[sha]; ok {
		return nil, ch
	}
	c.wait[sha] = make(chan struct{})
	return nil, nil
}

func (c *TreeCache) finish(ctx context.Context, sha gitpack.SHA, ts []*Tree, ok bool) {
	timedLock(ctx, c.mu.TryLock, c.mu.Lock)
	defer c.mu.Unlock()
	if ok {
		for _, t := range ts {
			c.putLocked(t)
		}
	}
	close(c.wait[sha])
	delete(c.wait, sha)
}

func (c *TreeCache) Commit(ctx context.Context, st Store, sha gitpack.SHA) (gitpack.SHA, time.Time, error) {
	c.mu.Lock()
	m, ok := c.commits[sha]
	c.mu.Unlock()
	if ok {
		return m.tree, m.when, nil
	}
	tree, when, err := st.Commit(ctx, sha)
	if err != nil {
		return tree, when, err
	}
	c.mu.Lock()
	if len(c.commits) >= maxCommitMemos {
		clear(c.commits)
	}
	c.commits[sha] = commitMemo{tree, when}
	c.mu.Unlock()
	return tree, when, nil
}
