// Package treeindex encodes the trees of one commit as one object: directories in breadth-first order, the entries of
// a directory together, in blocks that are compressed one by one, so a path or a directory is read from one block.
package treeindex

import (
	"encoding/binary"
	"math/bits"
)

const rankBlock = 512

type BitVec struct {
	w   []uint64
	n   int
	cum []uint32
}

func NewBitVec(n int) *BitVec    { return &BitVec{w: make([]uint64, (n+63)/64), n: n} }
func (b *BitVec) Set(i int)      { b.w[i>>6] |= 1 << (i & 63) }
func (b *BitVec) Get(i int) bool { return b.w[i>>6]>>(i&63)&1 == 1 }
func (b *BitVec) Build() {
	b.cum = make([]uint32, len(b.w)/(rankBlock/64)+2)
	c := uint32(0)
	for i, w := range b.w {
		if i%(rankBlock/64) == 0 {
			b.cum[i/(rankBlock/64)] = c
		}
		c += uint32(bits.OnesCount64(w))
	}
	b.cum[len(b.w)/(rankBlock/64)+1] = c
	if len(b.w)%(rankBlock/64) == 0 {
		b.cum[len(b.w)/(rankBlock/64)] = c
	}
}

// Rank1 counts the set bits in [0,i).
func (b *BitVec) Rank1(i int) int {
	blk := i / rankBlock
	c := int(b.cum[blk])
	for w := blk * (rankBlock / 64); w < i>>6; w++ {
		c += bits.OnesCount64(b.w[w])
	}
	if r := i & 63; r != 0 {
		c += bits.OnesCount64(b.w[i>>6] & (1<<r - 1))
	}
	return c
}
func (b *BitVec) Rank0(i int) int { return i - b.Rank1(i) }

// Select1 is the position of the k-th (0-based) set bit.
func (b *BitVec) Select1(k int) int {
	lo, hi := 0, len(b.cum)-1
	for lo < hi {
		m := (lo + hi + 1) / 2
		if int(b.cum[m]) <= k {
			lo = m
		} else {
			hi = m - 1
		}
	}
	k -= int(b.cum[lo])
	for w := lo * (rankBlock / 64); w < len(b.w); w++ {
		c := bits.OnesCount64(b.w[w])
		if k < c {
			x := b.w[w]
			for ; k > 0; k-- {
				x &= x - 1
			}
			return w*64 + bits.TrailingZeros64(x)
		}
		k -= c
	}
	return -1
}
func (b *BitVec) Bytes() int { return len(b.w)*8 + len(b.cum)*4 }

// EF is an Elias-Fano encoded non-decreasing sequence.
type EF struct {
	n    int
	l    uint
	low  []uint64
	high *BitVec
}

func NewEF(vals []uint32, universe uint32) *EF {
	n := len(vals)
	l := uint(0)
	if n > 0 && universe/uint32(n) > 1 {
		l = uint(bits.Len32(universe/uint32(n)) - 1)
	}
	e := &EF{n: n, l: l, low: make([]uint64, (n*int(l)+63)/64+1)}
	e.high = NewBitVec(n + int(universe>>l) + 2)
	for i, v := range vals {
		lowv := uint64(v) & (1<<l - 1)
		pos := i * int(l)
		e.low[pos>>6] |= lowv << (pos & 63)
		if int(l) > 0 && (pos&63)+int(l) > 64 {
			e.low[pos>>6+1] |= lowv >> (64 - pos&63)
		}
		e.high.Set(int(v>>l) + i)
	}
	e.high.Build()
	return e
}
func (e *EF) Get(i int) uint32 {
	hi := uint32(e.high.Select1(i) - i)
	pos := i * int(e.l)
	var lowv uint64
	if e.l > 0 {
		lowv = e.low[pos>>6] >> (pos & 63)
		if (pos&63)+int(e.l) > 64 {
			lowv |= e.low[pos>>6+1] << (64 - pos&63)
		}
		lowv &= 1<<e.l - 1
	}
	return hi<<e.l | uint32(lowv)
}
func (e *EF) Bytes() int { return len(e.low)*8 + e.high.Bytes() }

func (b *BitVec) appendTo(out []byte) []byte {
	out = binary.AppendUvarint(out, uint64(b.n))
	for _, w := range b.w {
		out = binary.LittleEndian.AppendUint64(out, w)
	}
	return out
}

func readBitVec(b []byte) (*BitVec, []byte, bool) {
	n, k := binary.Uvarint(b)
	if k <= 0 || n > 1<<32 {
		return nil, nil, false
	}
	b = b[k:]
	words := (int(n) + 63) / 64
	if len(b) < words*8 {
		return nil, nil, false
	}
	v := NewBitVec(int(n))
	for i := range words {
		v.w[i] = binary.LittleEndian.Uint64(b[i*8:])
	}
	v.Build()
	return v, b[words*8:], true
}

func (e *EF) appendTo(out []byte) []byte {
	out = binary.AppendUvarint(out, uint64(e.n))
	out = binary.AppendUvarint(out, uint64(e.l))
	out = binary.AppendUvarint(out, uint64(len(e.low)))
	for _, w := range e.low {
		out = binary.LittleEndian.AppendUint64(out, w)
	}
	return e.high.appendTo(out)
}

func readEF(b []byte) (*EF, []byte, bool) {
	n, k := binary.Uvarint(b)
	if k <= 0 || n > 1<<32 {
		return nil, nil, false
	}
	b = b[k:]
	l, k := binary.Uvarint(b)
	if k <= 0 || l > 32 {
		return nil, nil, false
	}
	b = b[k:]
	lw, k := binary.Uvarint(b)
	if k <= 0 || lw > 1<<32 || uint64(len(b)-k) < lw*8 {
		return nil, nil, false
	}
	b = b[k:]
	e := &EF{n: int(n), l: uint(l), low: make([]uint64, lw)}
	for i := range e.low {
		e.low[i] = binary.LittleEndian.Uint64(b[i*8:])
	}
	h, rest, ok := readBitVec(b[lw*8:])
	e.high = h
	return e, rest, ok
}
