package store

import (
	"container/list"
	"sync"

	"go.majorcontext.com/motte/internal/midx"
)

const (
	maxManifestCacheBytes = 32 << 20
	// manifestHeapFactor is the charge for the decoded manifest as a multiple of its stored size. A decode of manifests of
	// 100 to 1500 index layers with every field set took 1.10 to 1.24 times the stored bytes of heap.
	manifestHeapFactor = 2
)

type manifestEntry struct {
	repo  string
	gen   int64
	m     midx.Manifest
	bytes int64
	packs int64
}

type manifestCache struct {
	mu   sync.Mutex
	max  int64
	used int64
	ll   *list.List
	at   map[string]*list.Element
}

func newManifestCache(max int64) *manifestCache {
	return &manifestCache{max: max, ll: list.New(), at: map[string]*list.Element{}}
}

func (c *manifestCache) get(repo string) (*manifestEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.at[repo]
	if !ok {
		return nil, false
	}
	c.ll.MoveToFront(el)
	return el.Value.(*manifestEntry), true
}

func (c *manifestCache) drop(repo string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.at[repo]; ok {
		c.used -= c.charge(c.ll.Remove(el).(*manifestEntry))
		delete(c.at, repo)
	}
}

func (c *manifestCache) charge(e *manifestEntry) int64 { return manifestHeapFactor * e.bytes }

func (c *manifestCache) put(e *manifestEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.at[e.repo]; ok {
		old := el.Value.(*manifestEntry)
		if old.gen >= e.gen {
			return
		}
		c.used -= c.charge(old)
		el.Value = e
		c.ll.MoveToFront(el)
	} else {
		c.at[e.repo] = c.ll.PushFront(e)
	}
	c.used += c.charge(e)
	for c.used > c.max && c.ll.Len() > 1 {
		el := c.ll.Back()
		v := c.ll.Remove(el).(*manifestEntry)
		delete(c.at, v.repo)
		c.used -= c.charge(v)
	}
}

func manifestPacks(m midx.Manifest) int64 {
	var n int64
	for _, l := range m.Layers {
		n += int64(l.NPacks)
	}
	return n
}
