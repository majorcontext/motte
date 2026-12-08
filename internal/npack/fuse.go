package npack

import (
	"math"
	"math/bits"

	"github.com/majorcontext/motte/internal/gitpack"
)

const (
	fuseHead   = 16
	fuseMaxSeg = 1 << 18
)

type fuse struct {
	seed           uint64
	segLen, segCnt uint64
	fp             []byte
}

func fuseKey(oid gitpack.SHA) uint64 { return le.Uint64(oid[:8]) }

func murmur64(h uint64) uint64 {
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	return h ^ h>>33
}

func (f *fuse) slots(key uint64) (uint64, [3]uint64) { return f.slotsOfHash(murmur64(key + f.seed)) }

func (f *fuse) contains(key uint64) bool {
	h, s := f.slots(key)
	return byte(h^h>>32)^f.fp[s[0]]^f.fp[s[1]]^f.fp[s[2]] == 0
}

func fuseShape(n int) (segLen, segCnt uint64) {
	if n < 2 {
		return 4, 1
	}
	segLen = min(max(uint64(1)<<int(math.Floor(math.Log(float64(n))/math.Log(3.33)+2.25)), 4), fuseMaxSeg)
	factor := max(1.125, 0.875+0.25*math.Log(1e6)/math.Log(float64(n)))
	capacity := uint64(math.Round(float64(n) * factor))
	segCnt = max((capacity+segLen-1)/segLen, 3) - 2
	return segLen, segCnt
}

func fuseSlots(n int) int64 {
	segLen, segCnt := fuseShape(n)
	return int64((segCnt + fuseAttempts/16 + 2) * segLen)
}

func fuseBound(n int) int64 { return fuseHead + fuseSlots(n) + 32 }

func buildFuse(keys []uint64, attempts int) []byte {
	segLen, segCnt := fuseShape(len(keys))
	slots := fuseSlots(len(keys))
	sc := &peelScratch{fp: make([]byte, slots), count: make([]uint32, slots), xor: make([]uint64, slots),
		queue: make([]uint64, 0, slots+3*int64(len(keys))), order: make([]peelStep, 0, len(keys))}
	for attempt := uint64(1); attempt <= uint64(attempts); attempt++ {
		if attempt%16 == 0 {
			segCnt++
		}
		n := (segCnt + 2) * segLen
		f := &fuse{seed: murmur64(attempt), segLen: segLen, segCnt: segCnt, fp: sc.fp[:n]}
		clear(f.fp)
		if f.peel(keys, sc) {
			b := make([]byte, fuseHead, fuseHead+len(f.fp)+32)
			le.PutUint64(b, f.seed)
			le.PutUint32(b[8:], uint32(segLen))
			le.PutUint32(b[12:], uint32(segCnt))
			b = append(b, f.fp...)
			s := sum256(b)
			return append(b, s[:]...)
		}
	}
	return nil
}

type peelStep struct{ slot, hash uint64 }

type peelScratch struct {
	fp    []byte
	count []uint32
	xor   []uint64
	queue []uint64
	order []peelStep
}

func (f *fuse) peel(keys []uint64, sc *peelScratch) bool {
	count, xor := sc.count[:len(f.fp)], sc.xor[:len(f.fp)]
	clear(count)
	clear(xor)
	for _, k := range keys {
		h, s := f.slots(k)
		for _, i := range s {
			count[i]++
			xor[i] ^= h
		}
	}
	queue := sc.queue[:0]
	for i, c := range count {
		if c == 1 {
			queue = append(queue, uint64(i))
		}
	}
	order := sc.order[:0]
	for len(queue) > 0 {
		i := queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		if count[i] != 1 {
			continue
		}
		h := xor[i]
		order = append(order, peelStep{i, h})
		_, s := f.slotsOfHash(h)
		for _, j := range s {
			count[j]--
			xor[j] ^= h
			if count[j] == 1 {
				queue = append(queue, j)
			}
		}
	}
	if len(order) != len(keys) {
		return false
	}
	for k := len(order) - 1; k >= 0; k-- {
		st := order[k]
		_, s := f.slotsOfHash(st.hash)
		f.fp[st.slot] = byte(st.hash^st.hash>>32) ^ f.fp[s[0]] ^ f.fp[s[1]] ^ f.fp[s[2]]
	}
	return true
}

func (f *fuse) slotsOfHash(h uint64) (uint64, [3]uint64) {
	hi, _ := bits.Mul64(h, f.segCnt*f.segLen)
	mask := f.segLen - 1
	return h, [3]uint64{hi, (hi + f.segLen) ^ (h>>18)&mask, (hi + 2*f.segLen) ^ h&mask}
}

func parseFuse(b []byte) (*fuse, error) {
	if len(b) < fuseHead+32 {
		return nil, ErrCorrupt
	}
	body := b[:len(b)-32]
	if sum256(body) != [32]byte(b[len(body):]) {
		return nil, ErrCorrupt
	}
	f := &fuse{seed: le.Uint64(b), segLen: uint64(le.Uint32(b[8:])), segCnt: uint64(le.Uint32(b[12:]))}
	if f.segLen < 4 || f.segLen > fuseMaxSeg || f.segLen&(f.segLen-1) != 0 || f.segCnt == 0 ||
		(f.segCnt+2)*f.segLen != uint64(len(body)-fuseHead) {
		return nil, ErrCorrupt
	}
	f.fp = make([]byte, len(body)-fuseHead)
	copy(f.fp, body[fuseHead:])
	return f, nil
}
