package store

import (
	"context"
	"errors"
	"io"
	"slices"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
)

type layerReader interface {
	find(ctx context.Context, at layerAt, sha gitpack.SHA) (object, bool, error)
	place(ctx context.Context, at layerAt, names []gitpack.SHA, open bool, out []placed) ([]placed, []gitpack.SHA, []gitpack.SHA, error)
	sizes(ctx context.Context, at layerAt, names []gitpack.SHA, out map[gitpack.SHA]int64) ([]gitpack.SHA, bool)
	absent(ctx context.Context, at layerAt, names []gitpack.SHA) ([]gitpack.SHA, error)
}

type layerAt struct {
	v *view
	i int
	h *layerH
}
type object interface {
	size() (int64, error)
	footprint(lazy bool) (int64, error)
	get(st *Stats, charge func(int64) error) (gitpack.Type, []byte, error)
	stream(ctx context.Context) (gitpack.Type, int64, io.ReadCloser, error)
}

var errWhole = errors.New("store: object reads whole")

type gitLayer interface {
	lookup(ctx context.Context, s *Service, h *layerH, sha gitpack.SHA, ord int) (int, int64, bool, error)
}

type idxLayer struct{ idx *gitpack.Pack }

type dirLayer struct{ dir *midx.Dir }

func (l *idxLayer) lookup(_ context.Context, _ *Service, _ *layerH, sha gitpack.SHA, ord int) (int, int64, bool, error) {
	if ord > 0 {
		return 0, 0, false, nil
	}
	off, ok := l.idx.Lookup(sha)
	return 0, off, ok, nil
}

func (l *dirLayer) lookup(ctx context.Context, s *Service, h *layerH, sha gitpack.SHA, ord int) (int, int64, bool, error) {
	r, ok, err := l.dir.Lookup(ctx, sha, ord, func(ctx context.Context, i int) ([]byte, error) { return s.block(ctx, h, l, i) })
	return int(r.Ord), int64(r.Off), ok, err
}

func (l *idxLayer) find(ctx context.Context, at layerAt, sha gitpack.SHA) (object, bool, error) {
	return findGit(ctx, at, l, sha)
}

func (l *dirLayer) find(ctx context.Context, at layerAt, sha gitpack.SHA) (object, bool, error) {
	return findGit(ctx, at, l, sha)
}

func findGit(ctx context.Context, at layerAt, g gitLayer, sha gitpack.SHA) (object, bool, error) {
	v, h := at.v, at.h
	ord, off, ok, err := g.lookup(ctx, v.s, h, sha, -1)
	if err != nil || !ok {
		return nil, false, err
	}
	e := v.s.openPack(v.prefix, h.packs[ord], h.entry.Class == midx.ClassMeta)
	o := &gitObject{sha: sha, e: e, off: off}
	o.p = e.p.Bind(reqReader{b: e.b, ctx: ctx, ahead: v.ahead, own: off, window: v.window}).WithLookup(func(name gitpack.SHA) (int64, bool) {
		_, off, ok, err := g.lookup(ctx, v.s, h, name, ord)
		if err != nil {
			o.be.err.Store(&err)
		}
		return off, ok && err == nil
	})
	return o, true, nil
}

func (l *idxLayer) place(_ context.Context, at layerAt, names []gitpack.SHA, open bool, out []placed) ([]placed, []gitpack.SHA, []gitpack.SHA, error) {
	absent := names[:0]
	for _, sha := range names {
		if off, ok := l.idx.Lookup(sha); ok {
			out = append(out, at.placed(sha, 0, off, open))
		} else {
			absent = append(absent, sha)
		}
	}
	return out, nil, absent, nil
}

func (l *dirLayer) place(ctx context.Context, at layerAt, names []gitpack.SHA, open bool, out []placed) ([]placed, []gitpack.SHA, []gitpack.SHA, error) {
	ns := midxNames(names)
	if err := at.v.s.readIndexRuns(ctx, at.h, l, ns); err != nil {
		return nil, nil, nil, err
	}
	recs, found, err := l.dir.LookupMany(ctx, ns, func(ctx context.Context, idx []int) ([][]byte, error) {
		return at.v.s.blocks(ctx, at.h, l, idx)
	})
	if err != nil {
		return nil, nil, nil, err
	}
	absent := names[:0]
	for j, sha := range names {
		if found[j] {
			out = append(out, at.placed(sha, int(recs[j].Ord), int64(recs[j].Off), open))
		} else {
			absent = append(absent, sha)
		}
	}
	return out, nil, absent, nil
}

func (l *idxLayer) absent(_ context.Context, _ layerAt, names []gitpack.SHA) ([]gitpack.SHA, error) {
	return slices.DeleteFunc(names, func(sha gitpack.SHA) bool { _, ok := l.idx.Lookup(sha); return ok }), nil
}

func (l *dirLayer) absent(ctx context.Context, at layerAt, names []gitpack.SHA) ([]gitpack.SHA, error) {
	ns := midxNames(names)
	if err := at.v.s.readIndexRuns(ctx, at.h, l, ns); err != nil {
		return nil, err
	}
	_, found, err := l.dir.LookupMany(ctx, ns, func(ctx context.Context, idx []int) ([][]byte, error) {
		return at.v.s.blocks(ctx, at.h, l, idx)
	})
	if err != nil {
		return nil, err
	}
	out := names[:0]
	for j, sha := range names {
		if !found[j] {
			out = append(out, sha)
		}
	}
	return out, nil
}

func (at layerAt) placed(sha gitpack.SHA, ord int, off int64, open bool) placed {
	h := at.h
	p := placed{sha: sha, pk: h.packs[ord], meta: h.entry.Class == midx.ClassMeta, off: off}
	if open {
		p.e = at.v.s.openPack(at.v.prefix, p.pk, p.meta)
	}
	return p
}

func (l *idxLayer) sizes(ctx context.Context, at layerAt, names []gitpack.SHA, out map[gitpack.SHA]int64) ([]gitpack.SHA, bool) {
	found, pos := make([]bool, len(names)), make([]int, len(names))
	for j, sha := range names {
		pos[j], found[j] = l.idx.Index(sha)
	}
	return at.storedSizes(ctx, names, found, pos, out), true
}

func (l *dirLayer) sizes(ctx context.Context, at layerAt, names []gitpack.SHA, out map[gitpack.SHA]int64) ([]gitpack.SHA, bool) {
	ns := midxNames(names)
	if err := at.v.s.readIndexRuns(ctx, at.h, l, ns); err != nil {
		return nil, false
	}
	_, found, pos, err := l.dir.LookupManyPos(ctx, ns, func(ctx context.Context, idx []int) ([][]byte, error) {
		return at.v.s.blocks(ctx, at.h, l, idx)
	})
	if err != nil {
		return nil, false
	}
	return at.storedSizes(ctx, names, found, pos, out), true
}

func (at layerAt) storedSizes(ctx context.Context, names []gitpack.SHA, found []bool, pos []int, out map[gitpack.SHA]int64) []gitpack.SHA {
	absent := names[:0]
	var hit []gitpack.SHA
	var held []int
	for j, sha := range names {
		if found[j] {
			hit, held = append(hit, sha), append(held, pos[j])
		} else {
			absent = append(absent, sha)
		}
	}
	for k, val := range at.v.storedSizes(ctx, at.v.layers[at.i], held) {
		if n, ok := midx.DecodeSize(val); ok {
			out[hit[k]] = n
		}
	}
	return absent
}

func midxNames(shas []gitpack.SHA) []midx.SHA {
	names := make([]midx.SHA, len(shas))
	for j, sha := range shas {
		names[j] = sha
	}
	return names
}

type gitObject struct {
	sha gitpack.SHA
	p   *gitpack.Pack
	e   *openPack
	off int64
	be  baseErr
}

func (o *gitObject) size() (int64, error) {
	n, _, err := o.p.Size(o.sha)
	if errors.Is(err, gitpack.ErrNotFound) {
		return 0, o.be.missing()
	}
	return n, err
}

func (o *gitObject) footprint(lazy bool) (int64, error) {
	var n int64
	var err error
	if lazy {
		n, _, err = o.p.Opening(o.sha)
	} else {
		n, err = o.p.Footprint(o.sha)
	}
	switch {
	case errors.Is(err, gitpack.ErrNotFound):
		return 0, o.be.missing()
	case errors.Is(err, gitpack.ErrTooLarge):
		return 0, ErrTooLarge
	}
	return n, err
}

func (o *gitObject) get(st *Stats, charge func(int64) error) (gitpack.Type, []byte, error) {
	t, d, depth, err := o.p.GetCharged(o.sha, charge)
	st.object(len(d), depth)
	switch {
	case errors.Is(err, gitpack.ErrNotFound):
		return 0, nil, o.be.missing()
	case errors.Is(err, gitpack.ErrTooLarge):
		return 0, nil, ErrTooLarge
	case errors.Is(err, gitpack.ErrCorrupt):
		return 0, nil, ErrInvalid
	}
	return t, d, err
}

func (o *gitObject) stream(ctx context.Context) (gitpack.Type, int64, io.ReadCloser, error) {
	sctx, cancel := context.WithCancel(ctx)
	p := o.e.p.Bind(&largeReader{s: o.e.b.svc, ctx: sctx, key: o.e.b.key, size: o.e.b.size}).WithLookup(func(name gitpack.SHA) (int64, bool) {
		return o.off, name == o.sha
	})
	t, size, rc, err := p.Stream(o.sha)
	switch {
	case err == nil:
		return t, size, cancelCloser{rc, cancel}, nil
	case errors.Is(err, gitpack.ErrDelta):
		err = errWhole
	case errors.Is(err, gitpack.ErrNotFound):
		err = ErrNotFound
	case errors.Is(err, gitpack.ErrTooLarge):
		err = ErrTooLarge
	case errors.Is(err, gitpack.ErrCorrupt):
		err = ErrInvalid
	}
	cancel()
	return 0, 0, nil, err
}
