package mtsx

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"maps"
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
			if r.IntN(3) == 0 && !l.Docs[d].Unsearched && !l.Docs[d].Refused {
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
	reserved := 0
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
		if k >= trigramSpace {
			for _, d := range p {
				if flagged := l.Docs[d].Unsearched && k == KeyUnsearched || l.Docs[d].Refused && k == KeyRefused; !flagged {
					return nil, fmt.Errorf("document %d in reserved list %d without its flag", d, k)
				}
			}
			reserved += len(p)
			continue
		}
		l.Postings[k] = p
	}
	for _, d := range l.Docs {
		if d.Unsearched || d.Refused {
			reserved--
		}
	}
	if reserved != 0 {
		return nil, fmt.Errorf("%d flagged documents missing from the reserved lists", -reserved)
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

type budget struct {
	limit, held, peak int64
}

func (b *budget) charge(n int64) error {
	if n > 0 && b.held+n > b.limit {
		return errors.New("over budget")
	}
	b.held += n
	b.peak = max(b.peak, b.held)
	return nil
}

func write(l *Layer, runLimit int64, b *budget, sc Scratch) ([]byte, error) {
	w, err := NewWriter(l.Root, sc, b.charge, runLimit)
	if err != nil {
		return nil, err
	}
	per := map[int][]uint32{}
	for _, k := range slices.Sorted(maps.Keys(l.Postings)) {
		for _, d := range l.Postings[k] {
			per[int(d)] = append(per[int(d)], k)
		}
	}
	for i, d := range l.Docs {
		if err := w.Doc(d, per[i]); err != nil {
			w.Abort()
			return nil, err
		}
	}
	for _, p := range l.Tombs {
		if err := w.Tomb(p); err != nil {
			w.Abort()
			return nil, err
		}
	}
	var out bytes.Buffer
	_, err = w.Finish(&out)
	return out.Bytes(), err
}

type failScratch struct {
	MemScratch
	createAt, writeAt, closeAt, calls int
	injected                          error
	flip                              int
}

type failFile struct {
	ScratchFile
	s *failScratch
}

func (f failFile) Write(p []byte) (int, error) {
	if f.s.calls++; f.s.calls == f.s.writeAt {
		return 0, f.s.injected
	}
	return f.ScratchFile.Write(p)
}

func (f failFile) Close() error {
	if f.s.calls++; f.s.calls == f.s.closeAt {
		return f.s.injected
	}
	return f.ScratchFile.Close()
}

func (s *failScratch) Open(name string) (io.ReadCloser, error) {
	r, err := s.MemScratch.Open(name)
	if err != nil || s.flip == 0 || name != "run00" {
		return r, err
	}
	b, _ := io.ReadAll(r)
	b[(s.flip-1)%len(b)] ^= 0x41
	return io.NopCloser(bytes.NewReader(b)), nil
}

func (s *failScratch) Create(name string) (ScratchFile, error) {
	if s.calls++; s.calls == s.createAt {
		return nil, s.injected
	}
	f, err := s.MemScratch.Create(name)
	return failFile{f, s}, err
}

func TestWriterSpillsRunsWithinItsBudget(t *testing.T) {
	t.Parallel()
	l := randomLayer(rand.New(rand.NewPCG(13, 14)), 200, 30, 1500)
	want := mustEncode(t, l)
	b := &budget{limit: 64 << 20}
	got, err := write(l, 256<<10, b, &MemScratch{})
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("spilled layer differs from one run: %v", err)
	}
	if b.held != 0 || b.peak > b.limit {
		t.Errorf("held %d after Finish, peak %d of %d", b.held, b.peak, b.limit)
	}
	for limit := int64(1 << 10); limit < b.peak; limit += b.peak / 13 {
		small, sc := &budget{limit: limit}, &MemScratch{}
		if _, err := write(l, 256<<10, small, sc); err == nil || small.held != 0 || sc.Live() != 0 {
			t.Errorf("a budget of %d: %v, held %d, open scratch files %d", limit, err, small.held, sc.Live())
		}
	}
	for at := 1; at < 40; at += 4 {
		for _, sc := range []*failScratch{{createAt: at, injected: errors.New("create failed")}, {writeAt: at, injected: errors.New("write failed")}, {closeAt: at, injected: errors.New("close failed")}} {
			b := &budget{limit: 64 << 20}
			_, err := write(l, 256<<10, b, sc)
			if err != nil && !errors.Is(err, sc.injected) || b.held != 0 || sc.Live() != 0 {
				t.Errorf("failure at call %d: %v, held %d, open scratch files %d", at, err, b.held, sc.Live())
			}
		}
	}
}

func TestWriterRefusesMoreKeysThanALayerHolds(t *testing.T) {
	t.Parallel()
	b := &budget{limit: 64 << 20}
	w, _ := NewWriter([20]byte{}, &MemScratch{}, b.charge, 0)
	w.keyLimit = 3
	for i, tris := range [][]uint32{{1, 2}, {3}, {4}} {
		if err := w.Doc(Doc{Path: fmt.Sprint(i)}, tris); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.Finish(io.Discard); err == nil || b.held != 0 {
		t.Errorf("four keys over a limit of three: %v, held %d", err, b.held)
	}
}

func TestWriterRefusesADamagedRun(t *testing.T) {
	t.Parallel()
	l := randomLayer(rand.New(rand.NewPCG(15, 16)), 20, 0, 6)
	for flip := 1; flip < 400; flip += 3 {
		sc := &failScratch{flip: flip}
		if _, err := write(l, 0, &budget{limit: 64 << 20}, sc); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("flip %d of the run: %v", flip, err)
		}
	}
}

func TestWriterChargesTheCapacityThatItHolds(t *testing.T) {
	t.Parallel()
	b := &budget{limit: 1 << 30}
	w, _ := NewWriter([20]byte{}, &MemScratch{}, b.charge, 1<<30)
	for i := range 3000 {
		if err := w.Doc(Doc{Path: fmt.Sprintf("%05d", i)}, []uint32{7, uint32(i%5 + 9)}); err != nil {
			t.Fatal(err)
		}
		held := int64(0)
		for _, l := range w.run {
			held += int64(cap(l))*4 + keyOverhead
		}
		if held != w.runBytes {
			t.Fatalf("document %d: posting lists hold %d bytes, charged %d", i, held, w.runBytes)
		}
	}
	for i := range 40 * BlockEntries {
		if err := w.Tomb(fmt.Sprintf("t%06d", i)); err != nil {
			t.Fatal(err)
		}
		want := int64(2*MaxBlock+copyBuffer) + w.runBytes
		for _, bw := range []*blockWriter{w.docs, w.tombs} {
			want += int64(cap(bw.offs.s))*8 + int64(cap(bw.firsts.s))*16
			for _, f := range bw.firsts.s {
				want += int64(len(f))
			}
		}
		if want != b.held {
			t.Fatalf("tombstone %d: the writer holds %d bytes, charged %d", i, want, b.held)
		}
	}
	w.Abort()
	if err := w.Doc(Doc{Path: "x"}, nil); !errors.Is(err, errAborted) || b.held != 0 {
		t.Errorf("after Abort: %v, held %d", err, b.held)
	}
}

func TestWriterRefusesWhatTheFormatCannotHold(t *testing.T) {
	t.Parallel()
	for _, k := range []uint32{trigramSpace + 2, 1<<32 - 1} {
		if _, err := Encode(&Layer{Docs: []Doc{{Path: "a"}}, Postings: map[uint32][]uint32{k: {0}}}); err == nil {
			t.Errorf("Encode accepted key %d", k)
		}
	}
	if _, err := parseDocs(append(appendName(nil, "", "a", 0), append(make([]byte, 21), flagUnsearch|flagRefused)...), 1, "a", ""); !errors.Is(err, ErrCorrupt) {
		t.Errorf("a document with both flags: %v", err)
	}
	w, err := NewWriter([20]byte{}, &MemScratch{}, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Doc(Doc{Path: "b"}, []uint32{3, 2}); err == nil {
		t.Error("trigrams out of order")
	}
	for name, step := range map[string]func(*Writer) error{
		"path order":    func(w *Writer) error { _ = w.Doc(Doc{Path: "b"}, nil); return w.Doc(Doc{Path: "a"}, nil) },
		"tomb order":    func(w *Writer) error { _ = w.Tomb("b"); return w.Tomb("b") },
		"not indexed":   func(w *Writer) error { return w.Doc(Doc{Path: "a", Unsearched: true}, []uint32{1}) },
		"trigram range": func(w *Writer) error { return w.Doc(Doc{Path: "a"}, []uint32{trigramSpace}) },
		"empty path":    func(w *Writer) error { return w.Doc(Doc{}, nil) },
		"both flags":    func(w *Writer) error { return w.Doc(Doc{Path: "a", Unsearched: true, Refused: true}, nil) },
	} {
		w, _ := NewWriter([20]byte{}, &MemScratch{}, nil, 0)
		if err := step(w); err == nil {
			t.Errorf("%s: accepted", name)
		} else if _, err := w.Finish(io.Discard); err == nil {
			t.Errorf("%s: Finish after a failure succeeded", name)
		}
	}
}
