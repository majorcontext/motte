package server

import "sync"

const goneEntries = 4096

// boundedSet is a set of at most goneEntries strings that drops the oldest one when it is full.
type boundedSet struct {
	mu    sync.Mutex
	set   map[string]struct{}
	order []string
}

func (b *boundedSet) has(k string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.set[k]
	return ok
}

// add reports whether k was new.
func (b *boundedSet) add(k string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.set[k]; ok {
		return false
	}
	if b.set == nil {
		b.set = make(map[string]struct{}, goneEntries)
	}
	if len(b.order) == goneEntries {
		delete(b.set, b.order[0])
		b.order = append(b.order[:0], b.order[1:]...)
	}
	b.set[k] = struct{}{}
	b.order = append(b.order, k)
	return true
}
