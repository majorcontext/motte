package npack

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/midx"
)

func reseal(b []byte) [32]byte {
	n := uint64(len(b))
	t := b[n-TrailerSize:]
	dirOff, dirLen := le.Uint64(t[16:]), le.Uint64(t[24:])
	dir := b[dirOff : dirOff+dirLen]
	for i := uint64(0); i+FenceSize <= dirLen; i += FenceSize {
		f := parseFence(dir[i:])
		if f.off+uint64(f.count)*EntrySize <= dirOff {
			s := sum256(b[f.off : f.off+uint64(f.count)*EntrySize])
			copy(dir[i+32:], s[:])
		}
	}
	s := sum256(dir)
	copy(t[48:], s[:])
	return sum256(t)
}

func TestResealedStructuralDamageIsRejected(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterOptions{})
	var oids []gitpack.SHA
	for _, body := range [][]byte{[]byte("a"), []byte("b"), bytes.Repeat([]byte("zz"), 5000), bytes.Repeat([]byte("q"), ChunkSize+5)} {
		oid, err := w.Add(gitpack.Blob, body)
		if err != nil {
			t.Fatal(err)
		}
		oids = append(oids, oid)
	}
	tip, err := w.Add(gitpack.Commit, fmt.Appendf(nil, "tree %s\nparent %s\n\n", oids[0], oids[1]))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Close(); err != nil {
		t.Fatal(err)
	}
	good := buf.Bytes()
	n := len(good)
	page := int(le.Uint64(good[n-TrailerSize+16:])) - 7*EntrySize
	dir := n - TrailerSize - FenceSize
	cases := map[string]func(b []byte){
		"reserved entry byte": func(b []byte) { b[page+46] = 1 },
		"kind 0":              func(b []byte) { b[page+44] = 0 },
		"kind 5":              func(b []byte) { b[page+44] = 5 },
		"representation 4":    func(b []byte) { b[page+45] = 4 },
		"filter fingerprint":  func(b []byte) { b[int(le.Uint64(b[n-32:]))+20] ^= 1 },
		"filter bounds":       func(b []byte) { le.PutUint64(b[n-24:], le.Uint64(b[n-24:])+1) },
		"graph record":        func(b []byte) { b[int(le.Uint64(b[n-16:]))+40] ^= 1 },
		"graph bounds":        func(b []byte) { le.PutUint64(b[n-8:], le.Uint64(b[n-8:])-1) },
		"offset in header":    func(b []byte) { le.PutUint64(b[page+20:], 3) },
		"record in index":     func(b []byte) { le.PutUint64(b[page+20:], uint64(page)) },
		"length mismatch":     func(b []byte) { le.PutUint64(b[page+28:], le.Uint64(b[page+28:])+1) },
		"entries out of order": func(b []byte) {
			e := bytes.Clone(b[page : page+EntrySize])
			copy(b[page:], b[page+EntrySize:page+2*EntrySize])
			copy(b[page+EntrySize:], e)
		},
		"fence count 0":         func(b []byte) { le.PutUint32(b[dir+28:], 0) },
		"fence first differs":   func(b []byte) { b[dir] ^= 1 },
		"trailer reserved":      func(b []byte) { b[n-TrailerSize+12] = 1 },
		"trailer object count":  func(b []byte) { b[n-TrailerSize+32]++ },
		"header magic in trail": func(b []byte) { b[n-TrailerSize] = 'X' },
	}
	if p, err := Open(t.Context(), Bytes(bytes.Clone(good)), reseal(bytes.Clone(good)), Options{}); err != nil {
		t.Fatalf("an untouched resealed file: %v", err)
	} else if _, _, err := (Layers{p}).Object(t.Context(), oids[3], 1<<30); err != nil {
		t.Fatalf("an untouched resealed file: %v", err)
	}
	delta := bytes.Clone(good)
	delta[page+45] = 3
	if p, err := Open(t.Context(), Bytes(delta), reseal(delta), Options{}); err != nil {
		t.Fatal(err)
	} else if _, _, err := (Layers{p}).Lookup(t.Context(), oids[0]); !errors.Is(err, ErrDelta) {
		t.Errorf("representation 3: %v, want ErrDelta", err)
	}
	for name, mutate := range cases {
		b := bytes.Clone(good)
		mutate(b)
		sum := reseal(b)
		p, err := Open(t.Context(), Bytes(b), sum, Options{})
		for _, oid := range oids {
			if err != nil {
				break
			}
			_, _, err = Layers{p}.Object(t.Context(), oid, 1<<30)
		}
		if err == nil {
			_, _, err = Layers{p}.Commit(t.Context(), tip)
		}
		if !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v, want ErrCorrupt", name, err)
		}
	}
}

func TestDecodeAcceptsOneFrameOnly(t *testing.T) {
	t.Parallel()
	body := bytes.Repeat([]byte("one frame "), 500)
	frame := encoder.EncodeAll(body, nil)
	if got, err := decode(frame, uint64(len(body))); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("one frame: %v", err)
	}
	skippable := []byte{0x50, 0x2a, 0x4d, 0x18, 1, 0, 0, 0, 7}
	for name, rec := range map[string][]byte{
		"empty frame after": append(bytes.Clone(frame), encoder.EncodeAll(nil, nil)...),
		"skippable after":   append(bytes.Clone(frame), skippable...),
		"skippable before":  append(bytes.Clone(skippable), frame...),
		"trailing byte":     append(bytes.Clone(frame), 0),
	} {
		if _, err := decode(rec, uint64(len(body))); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v, want ErrCorrupt", name, err)
		}
	}
}

func TestFenceOffsetsThatWrapAreRejected(t *testing.T) {
	t.Parallel()
	f := fence{off: 1<<64 - 64, count: 1}
	dir := make([]byte, FenceSize)
	f.put(dir)
	tr := trailer{dirOff: HeaderSize, dirLen: FenceSize, objects: 1, length: HeaderSize + FenceSize + TrailerSize, dirSum: sum256(dir)}
	tb := tr.put()
	b := append(append(header(), dir...), tb...)
	if _, err := Open(t.Context(), Bytes(b), sum256(tb), Options{}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("a fence past the end of the file: %v, want ErrCorrupt", err)
	}
}

func TestGraphStructureIsChecked(t *testing.T) {
	t.Parallel()
	c := func(p ...midx.SHA) midx.Commit {
		return midx.Commit{SHA: midx.SHA{byte(len(p)), 9}, Tree: midx.SHA{7}, Parents: p}
	}
	good := buildGraph([]midx.Commit{c(), c(midx.SHA{0}), c(midx.SHA{0}, midx.SHA{1, 9}, midx.SHA{5})}, nil)
	if _, err := parseGraph(good); err != nil {
		t.Fatal(err)
	}
	rec := func(i, at int) int { return graphHeader + 60 + graphRecord*i + at }
	for name, mutate := range map[string]func(b []byte){
		"extension count":     func(b []byte) { b[12] = 1 },
		"order":               func(b []byte) { b[graphHeader] = 0xff },
		"external is in file": func(b []byte) { copy(b[graphHeader+60+3*graphRecord:], b[graphHeader:graphHeader+20]) },
		"parent out of range": func(b []byte) { le.PutUint32(b[rec(1, 32):], 5) },
		"second without first": func(b []byte) {
			le.PutUint32(b[rec(0, 36):], 0)
		},
		"edge list open": func(b []byte) { b[len(b)-33] &^= 0x80 },
		"edge list short": func(b []byte) {
			b[len(b)-37] |= 0x80
		},
	} {
		b := bytes.Clone(good)
		mutate(b)
		s := sum256(b[:len(b)-32])
		copy(b[len(b)-32:], s[:])
		if _, err := parseGraph(b); !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v, want ErrCorrupt", name, err)
		}
	}
	ext := func(ids ...uint32) []byte {
		b := bytes.Clone(good[:len(good)-32])
		le.PutUint32(b[12:], uint32(len(ids)))
		for _, id := range ids {
			b = append(le.AppendUint32(le.AppendUint32(b, id), 3), 1, 2, 3)
		}
		s := sum256(b)
		return append(b, s[:]...)
	}
	if g, err := parseGraph(ext(1, 7)); err != nil || g.n != 3 {
		t.Errorf("unknown extensions: %v, want them skipped", err)
	}
	if _, err := parseGraph(ext(7, 1)); !errors.Is(err, ErrCorrupt) {
		t.Errorf("extensions out of order: %v, want ErrCorrupt", err)
	}
}
