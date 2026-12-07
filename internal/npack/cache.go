package npack

import (
	"container/list"
	"sync"
	"unsafe"
)

const DefaultPageCache = 32 << 20

type pageKey struct {
	pack uint64
	page int
}

type pageItem struct {
	key     pageKey
	entries []Entry
}

type PageCache struct {
	mu     sync.Mutex
	budget int64
	bytes  int64
	order  *list.List
	items  map[pageKey]*list.Element
}

func NewPageCache(budget int64) *PageCache {
	if budget <= 0 {
		budget = DefaultPageCache
	}
	return &PageCache{budget: budget, order: list.New(), items: map[pageKey]*list.Element{}}
}

func pageCost(n int) int64 { return int64(n)*int64(unsafe.Sizeof(Entry{})) + 96 }

func (c *PageCache) Bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bytes
}

func (c *PageCache) get(pack uint64, page int) ([]Entry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.items[pageKey{pack, page}]
	if !ok {
		return nil, false
	}
	c.order.MoveToFront(el)
	return el.Value.(*pageItem).entries, true
}

func (c *PageCache) put(pack uint64, page int, es []Entry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := pageKey{pack, page}
	if _, ok := c.items[k]; ok {
		return
	}
	c.items[k] = c.order.PushFront(&pageItem{key: k, entries: es})
	c.bytes += pageCost(len(es))
	for c.bytes > c.budget && c.order.Len() > 1 {
		old := c.order.Remove(c.order.Back()).(*pageItem)
		delete(c.items, old.key)
		c.bytes -= pageCost(len(old.entries))
	}
}
