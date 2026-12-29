package store

import "go.majorcontext.com/motte/internal/gitpack"

type frontier struct {
	ahead []gitpack.SHA
	queue []gitpack.SHA
	seen  map[gitpack.SHA]bool
	base  map[gitpack.SHA]bool
	room  int
	added int
}

func newFrontier(start gitpack.SHA) *frontier {
	return &frontier{queue: []gitpack.SHA{start}, seen: map[gitpack.SHA]bool{}}
}

func (f *frontier) more() bool { return len(f.ahead)+len(f.queue) > 0 }

func (f *frontier) next() (gitpack.SHA, bool) {
	for f.more() {
		var id gitpack.SHA
		if len(f.ahead) > 0 {
			id, f.ahead = f.ahead[0], f.ahead[1:]
		} else {
			id, f.queue = f.queue[0], f.queue[1:]
		}
		if !f.seen[id] && !f.base[id] {
			f.seen[id] = true
			return id, true
		}
	}
	return gitpack.SHA{}, false
}

// expand stops for good at the first name past room: a later name queued after a dropped one would change the order.
func (f *frontier) expand(parents []gitpack.SHA) {
	for _, p := range parents {
		if f.room > 0 && f.added >= f.room {
			return
		}
		f.added++
		f.queue = append(f.queue, p)
	}
}

func (f *frontier) fork() *frontier {
	return &frontier{ahead: f.queue, seen: map[gitpack.SHA]bool{}, base: f.seen, room: 2 * walkAhead}
}

// plan gives the next want commits, at most, that the walk pops from id on and does not hold already, in the order that
// it pops them: id is popped and its parents are not yet expanded. It looks at most left pops ahead, reads the queue of
// the walk in place and queues at most 2*walkAhead names of its own. A commit whose parents the graphs do not give stays
// in the plan, and the plan goes on without its parents, so from there it holds commits that the walk pops soon, not in
// their exact order.
func (f *frontier) plan(id gitpack.SHA, want, left int, parents func(gitpack.SHA) ([]gitpack.SHA, bool), held func(gitpack.SHA) bool) []gitpack.SHA {
	sim := f.fork()
	batch := []gitpack.SHA{id}
	for c := id; len(batch) < min(want, 2*walkAhead) && left > 1; left-- {
		if ps, ok := parents(c); ok {
			sim.expand(ps)
		}
		var ok bool
		if c, ok = sim.next(); !ok {
			break
		}
		if !held(c) {
			batch = append(batch, c)
		}
	}
	return batch
}
