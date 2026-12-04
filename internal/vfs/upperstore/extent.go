package upperstore

import (
	"cmp"
	"slices"
)

// extent is a run of bytes of one node that a write record holds: segment seg, offset pos.
type extent struct {
	off, n int64
	seg    uint64
	pos    int64
}

func (x extent) end() int64 { return x.off + x.n }

// extents is sorted by offset and has no overlap. A method returns a new slice, so a reader that holds the
// old one is not disturbed.
type extents []extent

func (e extents) insert(x extent) extents {
	out := make(extents, 0, len(e)+2)
	for _, o := range e {
		if o.end() <= x.off || o.off >= x.end() {
			out = append(out, o)
			continue
		}
		if o.off < x.off {
			out = append(out, extent{off: o.off, n: x.off - o.off, seg: o.seg, pos: o.pos})
		}
		if o.end() > x.end() {
			out = append(out, extent{off: x.end(), n: o.end() - x.end(), seg: o.seg, pos: o.pos + x.end() - o.off})
		}
	}
	out = append(out, x)
	slices.SortFunc(out, func(a, b extent) int { return cmp.Compare(a.off, b.off) })
	return out
}

func (e extents) cut(size int64) extents {
	var out extents
	for _, o := range e {
		if o.off < size {
			o.n = min(o.n, size-o.off)
			out = append(out, o)
		}
	}
	return out
}

// above returns the extents that live in a segment after id.
func (e extents) above(id uint64) extents {
	var out extents
	for _, o := range e {
		if o.seg > id {
			out = append(out, o)
		}
	}
	return out
}
