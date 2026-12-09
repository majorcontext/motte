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
	src   Source
	after []byte
	emit  func(Change) Verdict
	stop  bool
}

func Diff(ctx context.Context, src Source, oldTree, newTree *SHA, after []byte, emit func(Change) Verdict) (complete bool, err error) {
	w := &walker{src: src, after: after, emit: emit}
	if err := w.dir(ctx, nil, oldTree, newTree); err != nil {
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

func join(prefix, name []byte, dir bool) []byte {
	out := make([]byte, 0, len(prefix)+len(name)+1)
	out = append(append(out, prefix...), name...)
	if dir {
		out = append(out, '/')
	}
	return out
}

func (w *walker) dir(ctx context.Context, prefix []byte, a, b *SHA) error {
	if a != nil && b != nil && *a == *b {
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
	i, j := 0, 0
	for (i < len(ea) || j < len(eb)) && !w.stop {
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
		if err := w.pair(ctx, prefix, x, y); err != nil {
			return err
		}
	}
	return nil
}

func (w *walker) pair(ctx context.Context, prefix []byte, x, y *Entry) error {
	e := x
	if e == nil {
		e = y
	}
	if e.IsDir() {
		sub := join(prefix, e.Name, true)
		if w.skipDir(sub) {
			return nil
		}
		var a, b *SHA
		if x != nil {
			a = &x.SHA
		}
		if y != nil {
			b = &y.SHA
		}
		return w.dir(ctx, sub, a, b)
	}
	if x != nil && y != nil && x.Mode == y.Mode && x.SHA == y.SHA {
		return nil
	}
	path := join(prefix, e.Name, false)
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
