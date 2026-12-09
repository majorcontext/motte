package store

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/npack"
)

// locationMisses bounds the reads that a file with wrong rows wastes for one walk.
const locationMisses = 8

// walkLocs holds no graph: a held graph would outlive its eviction from the charged cache.
type walkLocs struct {
	mu         sync.Mutex
	misses     map[int]int
	direct     map[gitpack.SHA]bool
	blobLogged atomic.Bool
}

// errRelocate makes the walk read the commit again through the directory, so that the read reserves the length that
// the directory gives and not the length of a row that did not give the commit.
var errRelocate = errors.New("store: a commit location did not give its commit")

func (w *walkLocs) usable(i int, sha gitpack.SHA) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.misses[i] < locationMisses && !w.direct[sha]
}

func (w *walkLocs) miss(i int, sha gitpack.SHA) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.misses[i]++
	w.direct[sha] = true
}

func (v *view) rowsAt(i int, sha gitpack.SHA) bool {
	l := v.layers[i]
	if v.walk == nil || !l.IsNative() || graphID(l) == "" || !v.walk.usable(i, sha) {
		return false
	}
	_, bad := v.noGraph.Load(graphID(l))
	return !bad
}

type lookup int

const (
	lookDirectory lookup = iota
	lookLocated
	lookAbsent
)

// located answers lookAbsent only from the graph's proof that the file holds no commit of that name; every other
// doubt goes to the directory of the same layer.
func (v *view) located(ctx context.Context, i int, h *layerH, sha gitpack.SHA) (npack.Entry, lookup, error) {
	if may, err := h.nl.p.MayHold(ctx, sha); err != nil || !may {
		return npack.Entry{}, lookDirectory, v.s.nativeErr(err)
	}
	g, err := v.s.nativeGraph(ctx, v.prefix, v.layers[i])
	switch {
	case errors.Is(err, ErrNotFound), errors.Is(err, midx.ErrCorruptGraph):
		v.noGraph.Store(graphID(v.layers[i]), true)
		return npack.Entry{}, lookDirectory, nil
	case err != nil:
		return npack.Entry{}, lookDirectory, err
	}
	if e, ok := g.Locate(sha); ok {
		return e, lookLocated, nil
	}
	if g.HasLocations() && g.Absent(sha) {
		return npack.Entry{}, lookAbsent, nil
	}
	return npack.Entry{}, lookDirectory, nil
}

func (v *view) placeLocated(ctx context.Context, shas []gitpack.SHA) ([]placed, error) {
	var out []placed
	var rest []gitpack.SHA
next:
	for _, sha := range shas {
		for i := len(v.layers) - 1; i >= 0; i-- {
			if !v.rowsAt(i, sha) {
				continue
			}
			h, err := v.handle(ctx, i)
			if err != nil {
				return nil, err
			}
			e, how, err := v.located(ctx, i, h, sha)
			if err != nil {
				return nil, err
			}
			if how == lookLocated {
				out = append(out, placed{sha: sha, nat: true, pk: midx.Pack{Key: h.entry.Key, Bytes: h.entry.Size}, ne: e})
				continue next
			}
		}
		rest = append(rest, sha)
	}
	more, _, err := v.placeNamed(ctx, rest, true)
	return append(out, more...), err
}
func (o *nativeObject) locatedBody(rec []byte) ([]byte, error) {
	var d []byte
	var err error
	if rec != nil {
		o.at.v.s.nst.aheadReads.Add(1)
		d, err = npack.DecodeLocated(o.e, rec)
	} else {
		o.at.v.s.nst.bodyReads.Add(1)
		d, err = o.p.LocatedBody(o.ctx, o.e)
	}
	if !errors.Is(err, npack.ErrLocation) {
		return d, err
	}
	o.at.v.s.nst.corruptions.Add(1)
	o.at.v.walk.miss(o.at.i, o.e.OID)
	return nil, errRelocate
}
