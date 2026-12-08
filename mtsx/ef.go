package mtsx

import (
	"errors"
	"math/bits"
)

var ErrCorrupt = errors.New("mtsx: corrupt layer")

const maxUniverse = 1 << 40

func lowBits(n int, u uint64) int {
	if n == 0 || u/uint64(n) <= 1 {
		return 0
	}
	return bits.Len64(u/uint64(n)) - 1
}

func efLen(n int, u uint64) int {
	if n == 0 {
		return 0
	}
	if n < 0 || n > maxCount+1 || u > maxUniverse {
		return -1
	}
	l := lowBits(n, u)
	return (n*l+7)/8 + (n+int(u>>l)+1+7)/8
}

func appendEF[T uint32 | uint64](dst []byte, vals []T, u uint64) []byte {
	n := len(vals)
	if n == 0 {
		return dst
	}
	l := lowBits(n, u)
	low := make([]byte, (n*l+7)/8)
	high := make([]byte, (n+int(u>>l)+1+7)/8)
	for i, v := range vals {
		for b := range l {
			if uint64(v)>>b&1 == 1 {
				p := i*l + b
				low[p/8] |= 1 << (p % 8)
			}
		}
		p := int(uint64(v)>>l) + i
		high[p/8] |= 1 << (p % 8)
	}
	return append(append(dst, low...), high...)
}

func decodeEF[T uint32 | uint64](b []byte, n int, u uint64) ([]T, error) {
	if n < 0 || len(b) != efLen(n, u) || (n > 0 && u == 0) {
		return nil, ErrCorrupt
	}
	if n == 0 {
		return nil, nil
	}
	l := lowBits(n, u)
	low, high := b[:(n*l+7)/8], b[(n*l+7)/8:]
	if pad := n * l % 8; pad != 0 && low[len(low)-1]>>pad != 0 {
		return nil, ErrCorrupt
	}
	out := make([]T, 0, n)
	var prev uint64
	for p := 0; p < len(high)*8; p++ {
		if p%8 == 0 && high[p/8] == 0 {
			p += 7
			continue
		}
		if high[p/8]>>(p%8)&1 == 0 {
			continue
		}
		i := len(out)
		if i == n {
			return nil, ErrCorrupt
		}
		var lv uint64
		for k := range l {
			q := i*l + k
			lv |= uint64(low[q/8]>>(q%8)&1) << k
		}
		v := uint64(p-i)<<l | lv
		if v >= u || (i > 0 && v <= prev) {
			return nil, ErrCorrupt
		}
		prev = v
		out = append(out, T(v))
	}
	if len(out) != n {
		return nil, ErrCorrupt
	}
	return out, nil
}
