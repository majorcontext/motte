package npack_test

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/midx"
	"github.com/majorcontext/motte/internal/npack"
)

func commit(when int, parents ...gitpack.SHA) obj {
	b := fmt.Appendf(nil, "tree %s\n", gitpack.Hash(gitpack.Tree, nil))
	for _, p := range parents {
		b = fmt.Appendf(b, "parent %s\n", p)
	}
	b = fmt.Appendf(b, "author A <a> %d +0000\ncommitter C <c> %d +0000\n\nm\n", when, when)
	return obj{gitpack.Commit, b}
}

func TestGraphAnswersAsTheCommitObjects(t *testing.T) {
	t.Parallel()
	id := func(o obj) gitpack.SHA { return gitpack.Hash(o.kind, o.body) }
	lost, lost2 := gitpack.SHA{1}, gitpack.SHA{2}
	r := commit(1)
	a, b := commit(2, id(r)), commit(3, id(r))
	m := commit(4, id(a), id(b))
	o := commit(5, id(a), id(b), id(m))
	u1 := commit(6, lost)
	u2 := commit(7, id(u1))
	u3 := commit(8, id(u2))
	wide := commit(9, slices.Repeat([]gitpack.SHA{id(r)}, npack.MaxParents+1)...)
	blob := obj{gitpack.Blob, []byte("not a commit")}
	n, k, p := commit(10, id(o)), commit(11, id(u3)), commit(12, lost2, id(r))
	want := map[gitpack.SHA]uint32{id(r): 1, id(a): 2, id(b): 2, id(m): 3, id(o): 4, id(n): 5}

	oldB, oldInfo := build(t, []obj{u3, o, r, a, m, b, u1, u2, wide, blob}, npack.WriterOptions{})
	older := npack.Layers{open(t, oldB, oldInfo)}
	gen := func(s gitpack.SHA) uint32 {
		c, _, err := older.Commit(t.Context(), s)
		if err != nil {
			t.Error(err)
		}
		return c.Gen
	}
	newB, newInfo := build(t, []obj{n, k, p}, npack.WriterOptions{Generation: gen})
	src := &counting{Bytes: newB}
	l := npack.Layers{open(t, src, newInfo), older[0]}
	check := func(cs ...obj) {
		for _, c := range cs {
			got, ok, err := l.Commit(t.Context(), id(c))
			w, _ := midx.ParseCommit(id(c), c.body)
			w.Gen = want[id(c)]
			if err != nil || !ok || got.Tree != w.Tree || got.Time != w.Time || got.Gen != w.Gen || !slices.Equal(got.Parents, w.Parents) {
				t.Errorf("commit %s: %+v %v %v, want %+v", id(c), got, ok, err, w)
			}
		}
	}
	check(r, a, b, m, o, u1, u2, u3, n, k, p)
	if reads := src.reads.Load(); reads != 2 {
		t.Errorf("%d reads of the newer file, want the open and the graph", reads)
	}
	check(wide)
	if g, err := older[0].Graph(t.Context()); err != nil || g.Len() != 8 {
		t.Errorf("graph of the older file: %v, want 8 commits without the wide one", err)
	}
	if _, ok, err := l.Commit(t.Context(), lost); ok || err != nil {
		t.Errorf("an absent commit: %v %v", ok, err)
	}
	if _, _, err := l.Commit(t.Context(), id(blob)); !errors.Is(err, npack.ErrNotCommit) {
		t.Errorf("a blob: %v, want ErrNotCommit", err)
	}
	plainB, plainInfo := build(t, []obj{r, a}, npack.WriterOptions{NoGraph: true})
	plain := open(t, plainB, plainInfo)
	if g, err := plain.Graph(t.Context()); g != nil || err != nil {
		t.Errorf("NoGraph: %v %v", g, err)
	}
	if c, ok, err := (npack.Layers{plain}).Commit(t.Context(), id(a)); !ok || err != nil || c.Parents[0] != id(r) || c.Gen != 0 {
		t.Errorf("a commit read as an object: %+v %v %v", c, ok, err)
	}
}

func TestGenerationsStopBelowTheLimit(t *testing.T) {
	t.Parallel()
	for outside, want := range map[uint32][2]uint32{math.MaxUint32 - 3: {math.MaxUint32 - 2, math.MaxUint32 - 1}, math.MaxUint32 - 2: {math.MaxUint32 - 1, 0}, math.MaxUint32 - 1: {}} {
		top := commit(1, gitpack.SHA{3})
		child := commit(2, gitpack.Hash(top.kind, top.body))
		b, info := build(t, []obj{child, top}, npack.WriterOptions{Generation: func(gitpack.SHA) uint32 { return outside }})
		l := npack.Layers{open(t, b, info)}
		for i, c := range []obj{top, child} {
			if got, _, err := l.Commit(t.Context(), gitpack.Hash(c.kind, c.body)); err != nil || got.Gen != want[i] {
				t.Errorf("outside %d, commit %d: generation %d %v, want %d", outside, i, got.Gen, err, want[i])
			}
		}
	}
}

func TestResolverFillsGenerationsOnceTheAncestryArrives(t *testing.T) {
	t.Parallel()
	id := func(o obj) gitpack.SHA { return gitpack.Hash(o.kind, o.body) }
	r := commit(1)
	a := commit(2, id(r))
	tip := commit(3, id(a))
	one := func(gen func(gitpack.SHA) uint32, objs ...obj) *npack.Pack {
		b, info := build(t, objs, npack.WriterOptions{Generation: gen})
		return open(t, b, info)
	}
	res := npack.NewResolver(100)
	add := func(ps ...*npack.Pack) {
		if err := res.Add(t.Context(), ps...); err != nil {
			t.Fatal(err)
		}
	}
	check := func(pending int, gens ...uint32) {
		t.Helper()
		if n := res.Pending(); n != pending {
			t.Errorf("%d pending, want %d", n, pending)
		}
		for i, c := range []obj{r, a, tip} {
			if g := res.Generation(id(c)); g != gens[i] {
				t.Errorf("commit %d: generation %d, want %d", i, g, gens[i])
			}
		}
	}
	pt, pa := one(nil, tip), one(nil, a)
	add(pt)
	p9 := one(nil, commit(9))
	add(pa, p9)
	check(2, 0, 0, 0)
	compact := one(nil, a, tip)
	add(compact)
	res.Remove(pt, pa)
	check(2, 0, 0, 0)
	pr := one(nil, r)
	add(pr)
	check(0, 0, 2, 3)
	gen := func(s gitpack.SHA) uint32 { return res.Generation(s) }
	if c, _, _ := (npack.Layers{one(gen, commit(4, id(tip)))}).Commit(t.Context(), id(commit(4, id(tip)))); c.Gen != 4 {
		t.Errorf("a child written through the resolver: generation %d, want 4", c.Gen)
	}
	res.Remove(compact)
	check(0, 0, 0, 0)
	orphan := one(nil, commit(5, gitpack.SHA{7}))
	add(orphan)
	res.Remove(orphan)
	check(0, 0, 0, 0)
	fresh := npack.NewResolver(100)
	if err := fresh.Add(t.Context(), p9, pr); err != nil || res.Bytes() != fresh.Bytes() {
		t.Errorf("%d bytes after the removals, want %d as a new resolver of the same files: %v", res.Bytes(), fresh.Bytes(), err)
	}

	res = npack.NewResolver(100)
	add(one(nil, a), pr)
	res.Remove(pr)
	check(0, 0, 2, 0)

	res = npack.NewResolver(100)
	add(one(nil, tip), one(nil, a))
	add(one(func(gitpack.SHA) uint32 { return 1 }, a))
	check(0, 0, 2, 3)

	res = npack.NewResolver(1)
	add(one(nil, tip), one(nil, a))
	add(pr)
	check(0, 0, 0, 0)
}

func TestResolverTakesAKnownCopyInAnyOrder(t *testing.T) {
	t.Parallel()
	id := func(o obj) gitpack.SHA { return gitpack.Hash(o.kind, o.body) }
	m := commit(1)
	a := commit(2, id(m), id(m))
	b := commit(3, id(a))
	one := func(gen uint32, objs ...obj) *npack.Pack {
		bs, info := build(t, objs, npack.WriterOptions{Generation: func(gitpack.SHA) uint32 { return gen }})
		return open(t, bs, info)
	}
	for name, order := range map[string][][]int{"known first": {{0}, {1}}, "shallow first": {{1}, {0}}, "one call": {{0, 1}}, "one call, shallow first": {{1, 0}}} {
		packs := []*npack.Pack{one(1, a), one(0, a, b), one(0, m)}
		res := npack.NewResolver(10)
		for _, step := range append(order, []int{2}) {
			ps := make([]*npack.Pack, len(step))
			for i, j := range step {
				ps[i] = packs[j]
			}
			if err := res.Add(t.Context(), ps...); err != nil {
				t.Fatal(err)
			}
		}
		if ga, gb, n, left := res.Generation(id(a)), res.Generation(id(b)), res.Pending(), npack.Leftover(res); ga != 2 || gb != 3 || n != 0 || left > 3 {
			t.Errorf("%s: generations %d %d, %d pending, %d waits and slots left; want 2 3, 0 and at most the slots of a, b and the name they waited on", name, ga, gb, n, left)
		}
	}

	var kids []obj
	for i := range 2000 {
		kids = append(kids, commit(10+i, id(m)))
	}
	res := npack.NewResolver(5000)
	for _, p := range []*npack.Pack{one(0, kids...), one(1, kids...)} {
		if err := res.Add(t.Context(), p); err != nil {
			t.Fatal(err)
		}
	}
	if left := npack.Leftover(res); left != 0 {
		t.Errorf("%d waits and slots left after the siblings settled, want 0", left)
	}
}

func TestResolverReadsDuringAdd(t *testing.T) {
	t.Parallel()
	objs := []obj{commit(0)}
	for i := 1; i < 200; i++ {
		objs = append(objs, commit(i, gitpack.Hash(gitpack.Commit, objs[i-1].body)))
	}
	b, info := build(t, objs[1:], npack.WriterOptions{})
	rb, rinfo := build(t, objs[:1], npack.WriterOptions{})
	res := npack.NewResolver(1000)
	if err := res.Add(t.Context(), open(t, b, info)); err != nil {
		t.Fatal(err)
	}
	last := gitpack.Hash(gitpack.Commit, objs[199].body)
	done := make(chan uint32)
	go func() {
		var g uint32
		for g == 0 {
			g = res.Generation(last)
		}
		done <- g
	}()
	if err := res.Add(t.Context(), open(t, rb, rinfo)); err != nil {
		t.Fatal(err)
	}
	if g := <-done; g != 200 {
		t.Errorf("generation %d, want 200 or 0", g)
	}
}
