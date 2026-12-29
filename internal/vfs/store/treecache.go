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

var daemonTrees = newTreeTable(DefaultTreeEntries)

// TreesOf is the tree cache of a repository in a daemon. The caches of all repositories share one budget. A tree that a
// repository sees came from an answer of the store for that repository, and such an answer names only blobs that the
// repository has, so a blob that the node holds can be read through an entry of the tree with no question to the store.
func TreesOf(repo string) *TreeCache { return &TreeCache{treeTable: daemonTrees, repo: repo} }

// TreesOfLayers is the tree cache of the layers in a daemon, in the same budget. Repositories share a layer: the store
// gives a repository a layer only after it checked every tree and blob of the layer for that repository, so what one
// repository read of a layer is proven for each one that mounts it.
func TreesOfLayers() *TreeCache { return &TreeCache{treeTable: daemonTrees, repo: "\x00layers"} }

type commitMemo struct {
	tree gitpack.SHA
	when time.Time
}

// treeName is a tree or a commit of one repository.
type treeName struct {
	repo string
	sha  gitpack.SHA
}

// TreeCache is the part of a tree table that one repository sees.
type TreeCache struct {
	*treeTable
	repo string
}

// treeTable holds decoded trees and the tree of each commit that was asked for, in two generations of at most max/2
// entries each, except one tree that is larger: a tree that nothing used since the last rotation goes when the next
// rotation comes.
type treeTable struct {
	mu      sync.Mutex
	max, n  int
	cur     map[treeName]*Tree
	old     map[treeName]*Tree
	wait    map[treeName]chan struct{}
	commits map[treeName]commitMemo
}

func newTreeTable(max int) *treeTable {
	return &treeTable{max: max, cur: map[treeName]*Tree{}, old: map[treeName]*Tree{}, wait: map[treeName]chan struct{}{}, commits: map[treeName]commitMemo{}}
}

// NewTreeCache returns a cache of its own, for a process that serves one repository.
func NewTreeCache(max int) *TreeCache { return &TreeCache{treeTable: newTreeTable(max)} }

func (c *TreeCache) name(sha gitpack.SHA) treeName { return treeName{c.repo, sha} }

func (c *TreeCache) getLocked(sha gitpack.SHA) (*Tree, bool) {
	if t, ok := c.cur[c.name(sha)]; ok {
		return t, true
	}
	if t, ok := c.old[c.name(sha)]; ok {
		c.putLocked(t)
		return t, true
	}
	return nil, false
}

func (c *TreeCache) putLocked(t *Tree) {
	if _, ok := c.cur[c.name(t.SHA)]; ok {
		return
	}
	w := len(t.Entries) + 1
	if c.n > 0 && c.n+w > c.max/2 {
		c.old, c.cur, c.n = c.cur, map[treeName]*Tree{}, 0
	}
	c.cur[c.name(t.SHA)] = t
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
	if ch, ok := c.wait[c.name(sha)]; ok {
		return nil, ch
	}
	c.wait[c.name(sha)] = make(chan struct{})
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
	close(c.wait[c.name(sha)])
	delete(c.wait, c.name(sha))
}

func (c *TreeCache) Commit(ctx context.Context, st Store, sha gitpack.SHA) (gitpack.SHA, time.Time, error) {
	c.mu.Lock()
	m, ok := c.commits[c.name(sha)]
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
	c.commits[c.name(sha)] = commitMemo{tree, when}
	c.mu.Unlock()
	return tree, when, nil
}
