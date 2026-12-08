package trigram

import (
	"container/list"
	"fmt"
	"sync"

	"github.com/majorcontext/motte/internal/mtsx"
)

const cacheEntryBytes = 256

type lru[K comparable, V any] struct {
	mu    sync.Mutex
	max   int64
	used  int64
	items map[K]*list.Element
	order list.List
}

type lruEntry[K comparable, V any] struct {
	key  K
	val  V
	size int64
}

func newLRU[K comparable, V any](max int64) *lru[K, V] {
	return &lru[K, V]{max: max, items: make(map[K]*list.Element)}
}

func (c *lru[K, V]) get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.items[key]
	if !ok {
		var zero V
		return zero, false
	}
	c.order.MoveToFront(e)
	return e.Value.(*lruEntry[K, V]).val, true
}

func (c *lru[K, V]) put(key K, val V, size int64) {
	c.putFunc(key, size, func() V { return val })
}

func (c *lru[K, V]) putFunc(key K, size int64, val func() V) {
	size += cacheEntryBytes
	c.mu.Lock()
	defer c.mu.Unlock()
	if size > c.max {
		return
	}
	if _, ok := c.items[key]; ok {
		return
	}
	for c.used+size > c.max {
		last := c.order.Back()
		old := last.Value.(*lruEntry[K, V])
		c.order.Remove(last)
		delete(c.items, old.key)
		c.used -= old.size
	}
	c.items[key] = c.order.PushFront(&lruEntry[K, V]{key: key, val: val(), size: size})
	c.used += size
}

type rangeKey struct {
	space string
	key   string
	off   int64
	n     int
}

type caches struct {
	readers *lru[string, *mtsx.Reader]
	ranges  *lru[rangeKey, []byte]
}

type Readers struct {
	c     *caches
	space string
}

func NewReaders(readers, ranges int64) *Readers {
	return &Readers{c: &caches{readers: newLRU[string, *mtsx.Reader](readers), ranges: newLRU[rangeKey, []byte](ranges)}}
}

func (c *Readers) Within(space string) *Readers {
	if c == nil {
		return nil
	}
	return &Readers{c: c.c, space: space}
}

func (c *Readers) readerKey(l Layer) string {
	if c == nil {
		return ""
	}
	return fmt.Sprintf("%q\x00%s\x00%x\x00%d\x00%d", c.space, l.Key, l.ID.Root, l.ID.Size, l.ID.Checksum)
}

func (c *Readers) get(key string) *mtsx.Reader {
	if c == nil {
		return nil
	}
	r, _ := c.c.readers.get(key)
	return r
}

func (c *Readers) put(key string, r *mtsx.Reader) {
	if c != nil {
		c.c.readers.put(key, r.With(nil), r.Footprint()+int64(len(key)))
	}
}

func (c *Readers) rangeOf(key string, off int64, p []byte) bool {
	if c == nil {
		return false
	}
	b, ok := c.c.ranges.get(rangeKey{c.space, key, off, len(p)})
	if ok {
		copy(p, b)
	}
	return ok
}

func (c *Readers) keepRange(key string, off int64, b []byte) {
	if c != nil {
		c.c.ranges.putFunc(rangeKey{c.space, key, off, len(b)}, int64(len(b))+int64(len(key))+int64(len(c.space)), func() []byte {
			own := make([]byte, len(b))
			copy(own, b)
			return own
		})
	}
}
