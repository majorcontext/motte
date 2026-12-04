package upperstore

import "sync"

// refKey names a version file or a segment.
type refKey struct {
	seg  bool
	id   uint64
	name string
}

func versionKey(name string) refKey { return refKey{name: name} }
func segmentKey(id uint64) refKey   { return refKey{seg: true, id: id} }

// refs counts the readers of each version file and segment. A file that a checkpoint retires while a reader
// holds it waits in late until the last reader leaves.
type refs struct {
	mu   sync.Mutex
	n    map[refKey]int
	late map[refKey]bool
}

func (r *refs) acquire(keys []refKey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.n == nil {
		r.n, r.late = map[refKey]int{}, map[refKey]bool{}
	}
	for _, k := range keys {
		r.n[k]++
	}
}

// release drops the references and returns the retired keys that no reader holds any more.
func (r *refs) release(keys []refKey) []refKey {
	r.mu.Lock()
	defer r.mu.Unlock()
	var dead []refKey
	for _, k := range keys {
		if r.n[k]--; r.n[k] > 0 {
			continue
		}
		delete(r.n, k)
		if r.late[k] {
			delete(r.late, k)
			dead = append(dead, k)
		}
	}
	return dead
}

// retire reports whether k has no reader. Otherwise the last release returns it.
func (r *refs) retire(k refKey) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.n[k] == 0 {
		return true
	}
	r.late[k] = true
	return false
}
