package mtsx

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"math/rand/v2"
	"reflect"
	"runtime"
	"slices"
	"testing"
)

func fill(r *rand.Rand, b []byte) {
	for i := range b {
		b[i] = byte(r.Uint32())
	}
}

func randomLayer(r *rand.Rand, docs, tombs, keys int) *Layer {
	l := &Layer{Postings: map[uint32][]uint32{}}
	fill(r, l.Root[:])
	for i := range docs {
		d := Doc{Path: fmt.Sprintf("dir%03d/sub/f%06d.go", i/50, i), Size: r.Uint64N(1 << 22), Unsearched: r.IntN(9) == 0}
		d.Refused = !d.Unsearched && r.IntN(9) == 0
		fill(r, d.Blob[:])
		l.Docs = append(l.Docs, d)
	}
	for i := range tombs {
		l.Tombs = append(l.Tombs, fmt.Sprintf("gone/%05d", i))
	}
	for range keys {
		var p []uint32
		for d := range docs {
			if r.IntN(3) == 0 {
				p = append(p, uint32(d))
			}
		}
		if len(p) > 0 {
			l.Postings[r.Uint32N(trigramSpace)] = p
		}
	}
	return l
}

func readAll(b []byte) (*Layer, error) {
	x, err := Open(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		return nil, err
	}
	l := &Layer{Root: x.Identity().Root, Postings: map[uint32][]uint32{}}
	for i := range x.DocBlocks() {
		d, err := x.DocBlock(i)
		if err != nil {
			return nil, err
		}
		l.Docs = append(l.Docs, d...)
	}
	for i := range x.TombBlocks() {
		t, err := x.TombBlock(i)
		if err != nil {
			return nil, err
		}
		l.Tombs = append(l.Tombs, t...)
	}
	for _, k := range x.keys {
		p, err := x.Postings(k)
		if err != nil {
			return nil, err
		}
		if n, _, _ := x.Lookup(k); n != len(p) {
			return nil, fmt.Errorf("lookup of %d says %d documents, the list has %d", k, n, len(p))
		}
		l.Postings[k] = p
	}
	return l, nil
}

func mustEncode(t *testing.T, l *Layer) []byte {
	b, err := Encode(l)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestEncodeThenReadGivesTheLayer(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(1, 2))
	for _, n := range [][3]int{{0, 0, 0}, {1, 0, 1}, {255, 3, 40}, {256, 256, 9}, {257, 600, 70}, {700, 1, 200}} {
		want := randomLayer(r, n[0], n[1], n[2])
		got, err := readAll(mustEncode(t, want))
		if err != nil {
			t.Fatalf("layer %v: %v", n, err)
		}
		if len(got.Docs)+len(got.Tombs)+len(got.Postings) == 0 {
			got.Docs, got.Tombs = want.Docs, want.Tombs
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("layer %v: read back differs", n)
		}
	}
}

func TestRefusesEveryTruncationAndEveryFlippedByte(t *testing.T) {
	t.Parallel()
	b := mustEncode(t, randomLayer(rand.New(rand.NewPCG(3, 4)), 300, 20, 30))
	for n := range len(b) {
		if _, err := readAll(b[:n]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("prefix of %d of %d bytes: %v", n, len(b), err)
		}
	}
	for i := range b {
		c := bytes.Clone(b)
		c[i] ^= 0x10
		if _, err := readAll(c); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("flip of byte %d of %d: %v", i, len(b), err)
		}
	}
}

func reseal(b []byte, lo, hi int) {
	binary.LittleEndian.PutUint32(b[hi-4:], crc32.Checksum(b[lo:hi-4], castagnoli))
}

func TestRefusesWrongFieldsUnderValidChecksums(t *testing.T) {
	t.Parallel()
	l := randomLayer(rand.New(rand.NewPCG(5, 6)), 512, 5, 6)
	for i := range l.Docs {
		l.Docs[i].Path = fmt.Sprintf("%c%04d", 'a'+i/BlockEntries, i%BlockEntries)
		l.Docs[i].Size, l.Docs[i].Unsearched, l.Docs[i].Refused = 7, false, false
	}
	b := mustEncode(t, l)
	x, err := Open(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	foot := len(b) - FooterSize
	edits := map[string]func(c []byte){
		"documents +1":   func(c []byte) { c[foot+28]++ },
		"documents max":  func(c []byte) { binary.LittleEndian.PutUint32(c[foot+28:], 1<<31) },
		"tombstones -1":  func(c []byte) { c[foot+32]-- },
		"trigrams +1":    func(c []byte) { c[foot+36]++ },
		"postings +1":    func(c []byte) { c[foot+40]++ },
		"postings end":   func(c []byte) { c[foot+48]++ },
		"metadata end":   func(c []byte) { binary.LittleEndian.PutUint64(c[foot+72:], 1<<62) },
		"version":        func(c []byte) { c[foot+4] = 2 },
		"reserved":       func(c []byte) { c[foot+6] = 1 },
		"list overrun":   func(c []byte) { c[x.postOffs[1]-5] |= 0x80 },
		"metadata bit":   func(c []byte) { c[foot-1] |= 0x80 },
		"metadata first": func(c []byte) { c[x.tombEnd] ^= 1 },
		"blocks swapped": func(c []byte) {
			lo, mid, hi := x.postEnd, x.postEnd+x.docOff[1], x.postEnd+x.docOff[2]
			c2 := append(bytes.Clone(c[mid:hi]), c[lo:mid]...)
			if hi-mid == mid-lo {
				copy(c[lo:hi], c2)
			} else {
				t.Fatalf("blocks of %d and %d bytes", mid-lo, hi-mid)
			}
		},
	}
	for name, edit := range edits {
		c := bytes.Clone(b)
		edit(c)
		reseal(c, int(x.postOffs[0]), int(x.postOffs[1]))
		meta := c[x.tombEnd:foot]
		binary.LittleEndian.PutUint32(c[foot+80:], crc32.Checksum(meta, castagnoli))
		reseal(c, foot, len(c))
		if _, err := readAll(c); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func forged(docs uint32, count uint32, list []byte) []byte {
	meta := appendEF(nil, []uint64{0}, 1)
	meta = appendEF(meta, []uint64{0}, 1)
	meta = appendEF(meta, []uint32{7}, trigramSpace)
	meta = appendEF(meta, []uint64{0, uint64(len(list))}, uint64(len(list))+1)
	meta = appendEF(meta, []uint32{0, count}, uint64(count)+1)
	out := append(bytes.Clone(list), meta...)
	f := append([]byte(Magic), Version, 0, 0, 0)
	f = append(f, make([]byte, 20)...)
	for _, v := range []uint32{docs, 0, 1} {
		f = binary.LittleEndian.AppendUint32(f, v)
	}
	n := uint64(len(list))
	for _, v := range []uint64{uint64(count), n, n, n, uint64(len(out))} {
		f = binary.LittleEndian.AppendUint64(f, v)
	}
	f = binary.LittleEndian.AppendUint32(f, crc32.Checksum(meta, castagnoli))
	return append(out, seal(f, 0)...)
}

func TestOpenRefusesAListCountThatTheDocumentsCannotHold(t *testing.T) {
	t.Parallel()
	for count, size := range map[uint32]int{1: 5, 1<<32 - 1: 3} {
		b := forged(0, count, make([]byte, size))
		if _, err := Open(bytes.NewReader(b), int64(len(b))); !errors.Is(err, ErrCorrupt) {
			t.Errorf("a list of %d entries over no documents: %v", count, err)
		}
	}
}

func TestDecodeEFRefusesABadList(t *testing.T) {
	t.Parallel()
	good := appendEF(nil, []uint64{3, 9, 40, 41}, 64)
	if v, err := decodeEF[uint64](good, 4, 64); err != nil || !slices.Equal(v, []uint64{3, 9, 40, 41}) {
		t.Fatalf("decode of a good list: %v %v", v, err)
	}
	for name, c := range map[string]struct {
		b []byte
		n int
		u uint64
	}{
		"short":     {good[:len(good)-1], 4, 64},
		"count":     {good, 5, 64},
		"universe":  {good, 4, 41},
		"extra bit": {func() []byte { c := bytes.Clone(good); c[len(c)-1] |= 0x80; return c }(), 4, 64},
		"no bits":   {make([]byte, len(good)), 4, 64},
		"huge":      {good, 1 << 30, 64},
	} {
		if _, err := decodeEF[uint64](c.b, c.n, c.u); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := decodeEF[uint64](appendEF(nil, []uint64{5, 5}, 9), 2, 9); !errors.Is(err, ErrCorrupt) {
		t.Errorf("repeat in a list: %v", err)
	}
	if _, err := decodeEF[uint64]([]byte{0x81, 0x01}, 1, 4); !errors.Is(err, ErrCorrupt) {
		t.Errorf("padding bits: %v", err)
	}
	if efLen(maxCount+1, trigramSpace+1) < 0 {
		t.Error("the offsets of a full dictionary have no length")
	}
	x := &Reader{docFirst: []string{"a"}, tombFirst: []string{"a"}, docOff: []uint64{0, 1}, tombOff: []uint64{0, 1}}
	if _, err := x.DocBlock(math.MaxInt); !errors.Is(err, ErrCorrupt) {
		t.Errorf("DocBlock(MaxInt): %v", err)
	}
	if _, err := x.TombBlock(math.MaxInt); !errors.Is(err, ErrCorrupt) {
		t.Errorf("TombBlock(MaxInt): %v", err)
	}
}

func TestOpenOfAHostileFooterAllocatesLittle(t *testing.T) {
	b := mustEncode(t, randomLayer(rand.New(rand.NewPCG(7, 8)), 3, 1, 2))
	foot := len(b) - FooterSize
	c := bytes.Clone(b)
	binary.LittleEndian.PutUint32(c[foot+36:], maxCount)
	reseal(c, foot, len(c))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range 100 {
		if _, err := readAll(c); !errors.Is(err, ErrCorrupt) {
			t.Fatal(err)
		}
		if _, err := parseDocs(nil, BlockEntries, "", ""); !errors.Is(err, ErrCorrupt) {
			t.Fatal(err)
		}
		if _, err := parseTombs(make([]byte, 9), BlockEntries, "", ""); !errors.Is(err, ErrCorrupt) {
			t.Fatal(err)
		}
	}
	runtime.ReadMemStats(&after)
	if per := (after.TotalAlloc - before.TotalAlloc) / 100; per > 64<<10 {
		t.Errorf("a hostile footer cost %d bytes of allocation for each open", per)
	}
	big := mustEncode(t, randomLayer(rand.New(rand.NewPCG(11, 12)), 30, 300, 20000))
	var charged []int64
	refuse := errors.New("over budget")
	x, err := OpenWithin(bytes.NewReader(big), int64(len(big)), func(n int64) error { charged = append(charged, n); return nil })
	if err != nil || len(charged) != 2 {
		t.Fatalf("open charged %v: %v", charged, err)
	}
	if held := int64(len(x.keys)*4+cap(x.postOffs)*8+cap(x.cum)*4+(cap(x.docOff)+cap(x.tombOff))*8) + int64(len(x.docFirst)+len(x.tombFirst))*16; charged[1] < held {
		t.Errorf("charged %d for a dictionary that holds at least %d", charged[1], held)
	}
	for k := range 2 {
		runtime.ReadMemStats(&before)
		_, err := OpenWithin(bytes.NewReader(big), int64(len(big)), func(n int64) error {
			if k == 0 || n == charged[1] {
				return refuse
			}
			return nil
		})
		runtime.ReadMemStats(&after)
		if !errors.Is(err, refuse) || int64(after.TotalAlloc-before.TotalAlloc) > charged[0]+64<<10 {
			t.Errorf("refusal at charge %d: %v after %d bytes", k, err, after.TotalAlloc-before.TotalAlloc)
		}
	}
}

func FuzzReadAll(f *testing.F) {
	r := rand.New(rand.NewPCG(9, 10))
	for _, n := range [][3]int{{0, 0, 0}, {3, 1, 2}, {20, 2, 5}} {
		b, _ := Encode(randomLayer(r, n[0], n[1], n[2]))
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		l, err := readAll(b)
		if err == nil {
			if _, err := Encode(l); err != nil {
				t.Errorf("a layer that reads does not encode: %v", err)
			}
		}
	})
}

func FuzzParsersBelowTheChecksums(f *testing.F) {
	f.Add([]byte{3, 0, 5, 'a', 'b', 'c', 'd', 'e'}, uint16(3), uint8(0))
	f.Add(appendEF(nil, []uint32{1, 7}, 10), uint16(9), uint8(1))
	f.Add(appendEF(nil, []uint64{0, 4, 11}, 12), uint16(3), uint8(2))
	f.Fuzz(func(t *testing.T, b []byte, n uint16, which uint8) {
		x := &Reader{docs: int(n), tombs: int(n) % 600, postEnd: uint64(len(b)), docEnd: uint64(len(b)) * 2, tombEnd: uint64(len(b)) * 3}
		switch which % 5 {
		case 0:
			_, _ = parseDocs(b, int(n)%(BlockEntries+1), "", "")
		case 1:
			_, _ = decodeEF[uint32](b, int(n)%64, uint64(n)+1)
		case 2:
			_, _ = decodeEF[uint64](b, int(n)%64, uint64(n)*7+1)
		case 3:
			_, _ = parseTombs(b, int(n)%(BlockEntries+1), "", "")
		default:
			_ = x.parseMeta(b, int(n)%64, uint64(n))
		}
	})
}
