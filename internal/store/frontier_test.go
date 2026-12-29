package store

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
)

func TestThePlanOfAWalkIsTheOrderInWhichTheWalkPopsItsCommits(t *testing.T) {
	t.Parallel()
	bodies := map[gitpack.SHA][]byte{}
	graph := map[gitpack.SHA][]gitpack.SHA{}
	add := func(ps ...gitpack.SHA) gitpack.SHA {
		b := fmt.Sprintf("tree %s\n", gitpack.Hash(gitpack.Tree, nil))
		for _, p := range ps {
			b += fmt.Sprintf("parent %s\n", p)
		}
		b += fmt.Sprintf("\n%d\n", len(bodies))
		id := gitpack.Hash(gitpack.Commit, []byte(b))
		bodies[id], graph[id] = []byte(b), ps
		return id
	}
	base := add()
	a, b := base, base
	for i := range 300 {
		a, b = add(a), add(b)
		if i%50 == 0 {
			a = add(a, b)
		}
	}
	tip := add(a, b)
	parents := func(c gitpack.SHA) ([]gitpack.SHA, bool) { ps, ok := graph[c]; return ps, ok }
	var popped []gitpack.SHA
	var plans [][]gitpack.SHA
	_, _, err := runWalk(tip, 10000, 1<<30, func(id gitpack.SHA, _ int64, f *frontier) (gitpack.Type, []byte, error) {
		popped = append(popped, id)
		plans = append(plans, f.plan(id, walkAhead, walkAhead, parents, func(gitpack.SHA) bool { return false }))
		return gitpack.Commit, bodies[id], nil
	})
	if err != nil || len(popped) != len(bodies) {
		t.Fatalf("walk: %d of %d commits, %v", len(popped), len(bodies), err)
	}
	for i, p := range plans {
		if want := popped[i:min(i+walkAhead, len(popped))]; !slices.Equal(p, want) {
			t.Fatalf("the plan at pop %d differs from the next %d pops of the walk", i, len(want))
		}
	}
}

func TestAPlanQueuesABoundedNumberOfNamesAndLeavesTheWalkAlone(t *testing.T) {
	t.Parallel()
	name := func(i int) gitpack.SHA { return gitpack.SHA{byte(i >> 16), byte(i >> 8), byte(i), 2} }
	f := newFrontier(name(0))
	f.next()
	for i := 1; i <= 10000; i++ {
		f.expand([]gitpack.SHA{name(i)})
	}
	walk := slices.Clone(f.queue)
	sim := f.fork()
	for i := range 300 {
		ps := make([]gitpack.SHA, 64)
		for j := range ps {
			ps[j] = name(20000 + 64*i + j)
		}
		sim.expand(ps)
		sim.next()
	}
	if sim.added > 2*walkAhead || len(sim.seen) > 2*walkAhead || !slices.Equal(f.queue, walk) || len(f.seen) != 1 {
		t.Fatalf("a plan over 64 parents a commit queued %d names (%d seen), and the walk changed %v: want at most %d and no change", sim.added, len(sim.seen), !slices.Equal(f.queue, walk), 2*walkAhead)
	}
}

func TestAWalkThatEndsAtItsLimitWithADuplicateQueuedStopsAtTheLimit(t *testing.T) {
	t.Parallel()
	known := map[gitpack.SHA][]byte{}
	add := func(ps ...gitpack.SHA) gitpack.SHA {
		b := fmt.Sprintf("tree %s\n", gitpack.Hash(gitpack.Tree, nil))
		for _, p := range ps {
			b += fmt.Sprintf("parent %s\n", p)
		}
		b += fmt.Sprintf("\n%d\n", len(known))
		id := gitpack.Hash(gitpack.Commit, []byte(b))
		known[id] = []byte(b)
		return id
	}
	root := add()
	tip := add(add(root), add(root))
	a, complete, err := runWalk(tip, 4, 1<<20, func(id gitpack.SHA, _ int64, _ *frontier) (gitpack.Type, []byte, error) {
		return gitpack.Commit, known[id], nil
	})
	if err != nil || !complete || a.stop != stopLimit || len(a.commits) != 4 {
		t.Fatalf("walk of a diamond to its limit: %d commits, stop %d, %v; want 4 and the limit", len(a.commits), a.stop, err)
	}
	if _, ok := decodeWalk(encodeWalk(a, time.Now()), tip, 4, 1<<20); !ok {
		t.Fatal("the decoder refused the walk that the walk wrote")
	}
}
