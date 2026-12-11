package history

import (
	"bytes"
	"context"
)

type Source interface {
	Tree(ctx context.Context, id SHA) ([]Entry, error)
}

type Side struct {
	Mode uint32
	ID   SHA
}

type Change struct {
	Path []byte
	Old  *Side
	New  *Side
}

type Verdict int

const (
	Take Verdict = iota
	TakeAndStop
	Refuse
)

type walker struct {
	src     Source
	after   []byte
	maxPath int
	emit    func(Change) Verdict
	stop    bool
	path    []byte
	pre     Prefetcher
}

// Prefetcher is a Source that can read the trees of ids together before the walk asks for each. It is a hint: a tree
// that it does not read, the walk reads by Tree.
type Prefetcher interface {
	Prefetch(ctx context.Context, ids []SHA)
	Peek(ctx context.Context, ids []SHA) map[SHA][]Entry
}

const lookTrees = 2048

// Diff walks the trees and calls emit for each change in the order of the paths. A tree that lies deeper than maxPath
// bytes of path ends the walk with one Change that carries the path of the tree and no side, and a Refuse from emit
// ends it; the walk holds one path buffer and at most maxPath+3 frames, because a tree entry may have an empty name. A maxPath of zero sets no bound.
func Diff(ctx context.Context, src Source, oldTree, newTree *SHA, after []byte, maxPath int, emit func(Change) Verdict) (complete bool, err error) {
	w := &walker{src: src, after: after, maxPath: maxPath, emit: emit}
	w.pre, _ = src.(Prefetcher)
	if w.pre != nil && (oldTree == nil || newTree == nil || *oldTree != *newTree) {
		w.look(ctx, oldTree, newTree)
	}
	if err := w.dir(ctx, oldTree, newTree); err != nil {
		return false, err
	}
	return !w.stop, nil
}

func (w *walker) read(ctx context.Context, id *SHA) ([]Entry, error) {
	if id == nil {
		return nil, nil
	}
	return w.src.Tree(ctx, *id)
}

func (w *walker) skipDir(prefix []byte) bool {
	return w.after != nil && bytes.Compare(w.after, prefix) > 0 && !bytes.HasPrefix(w.after, prefix)
}

func (w *walker) skipLeaf(path []byte) bool {
	return w.after != nil && bytes.Compare(path, w.after) <= 0
}

func (w *walker) dir(ctx context.Context, a, b *SHA) error {
	if a != nil && b != nil && *a == *b {
		return nil
	}
	if w.maxPath > 0 && len(w.path)-1 > w.maxPath {
		w.stop = true
		w.emit(Change{Path: bytes.Clone(w.path)})
		return nil
	}
	ea, err := w.read(ctx, a)
	if err != nil {
		return err
	}
	eb, err := w.read(ctx, b)
	if err != nil {
		return err
	}
	var perr error
	merge(ea, eb, func(x, y *Entry) bool {
		if w.stop {
			return false
		}
		perr = w.pair(ctx, x, y)
		return perr == nil
	})
	return perr
}

func merge(ea, eb []Entry, f func(x, y *Entry) bool) {
	i, j := 0, 0
	for i < len(ea) || j < len(eb) {
		var x, y *Entry
		switch {
		case i == len(ea):
			y = &eb[j]
		case j == len(eb):
			x = &ea[i]
		default:
			switch c := cmpEntry(ea[i], eb[j]); {
			case c < 0:
				x = &ea[i]
			case c > 0:
				y = &eb[j]
			default:
				x, y = &ea[i], &eb[j]
			}
		}
		if x != nil {
			i++
		}
		if y != nil {
			j++
		}
		if !f(x, y) {
			return
		}
	}
}

type aheadPair struct {
	a, b *SHA
	path []byte
}

func (w *walker) look(ctx context.Context, oldTree, newTree *SHA) {
	frontier := []aheadPair{{oldTree, newTree, nil}}
	left := lookTrees
	for len(frontier) > 0 && left > 0 && ctx.Err() == nil {
		var ids []SHA
		for _, p := range frontier {
			for _, id := range []*SHA{p.a, p.b} {
				if id != nil && left > 0 {
					ids = append(ids, *id)
					left--
				}
			}
		}
		w.pre.Prefetch(ctx, ids)
		trees := w.pre.Peek(ctx, ids)
		var next []aheadPair
		for _, p := range frontier {
			if ctx.Err() != nil {
				return
			}
			ea, ok := peeked(trees, p.a)
			if !ok {
				continue
			}
			eb, ok := peeked(trees, p.b)
			if !ok {
				continue
			}
			merge(ea, eb, func(x, y *Entry) bool {
				e := x
				if e == nil {
					e = y
				}
				if !e.IsDir() || x != nil && y != nil && x.SHA == y.SHA {
					return true
				}
				path := append(append(bytes.Clone(p.path), e.Name...), '/')
				if w.maxPath > 0 && len(path)-1 > w.maxPath || w.skipDir(path) {
					return true
				}
				q := aheadPair{path: path}
				if x != nil {
					q.a = &x.SHA
				}
				if y != nil {
					q.b = &y.SHA
				}
				next = append(next, q)
				return true
			})
		}
		frontier = next
	}
}

func peeked(trees map[SHA][]Entry, id *SHA) ([]Entry, bool) {
	if id == nil {
		return nil, true
	}
	e, ok := trees[*id]
	return e, ok
}

func (w *walker) pair(ctx context.Context, x, y *Entry) error {
	e := x
	if e == nil {
		e = y
	}
	if e.IsDir() {
		keep := len(w.path)
		w.path = append(append(w.path, e.Name...), '/')
		defer func() { w.path = w.path[:keep] }()
		if w.skipDir(w.path) {
			return nil
		}
		var a, b *SHA
		if x != nil {
			a = &x.SHA
		}
		if y != nil {
			b = &y.SHA
		}
		return w.dir(ctx, a, b)
	}
	if x != nil && y != nil && x.Mode == y.Mode && x.SHA == y.SHA {
		return nil
	}
	path := append(bytes.Clone(w.path), e.Name...)
	if w.skipLeaf(path) {
		return nil
	}
	c := Change{Path: path}
	if x != nil {
		c.Old = &Side{x.Mode, x.SHA}
	}
	if y != nil {
		c.New = &Side{y.Mode, y.SHA}
	}
	switch w.emit(c) {
	case TakeAndStop:
		w.stop = true
	case Refuse:
		w.stop = true
	}
	return nil
}
