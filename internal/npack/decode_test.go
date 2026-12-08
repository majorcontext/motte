package npack_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/npack"
)

func TestDecodeRecordChecksTheEntryBeforeItDecodes(t *testing.T) {
	t.Parallel()
	noisy := make([]byte, 1000)
	for i := range noisy {
		noisy[i] = byte(rand.N(256))
	}
	objs := []obj{{gitpack.Blob, noisy}, {gitpack.Tree, bytes.Repeat([]byte("compressible "), 400)}, {gitpack.Blob, []byte{}}}
	src, info := build(t, objs, npack.WriterOptions{})
	p := open(t, src, info)
	var es [3]npack.Entry
	var recs [3][]byte
	for i, o := range objs {
		e, ok, err := p.Lookup(t.Context(), gitpack.Hash(o.kind, o.body))
		if err != nil || !ok {
			t.Fatal(ok, err)
		}
		es[i] = e
		recs[i] = []byte(src[e.Offset : e.Offset+e.Stored])
	}
	if es[0].Rep != npack.Raw || es[1].Rep != npack.Zstd {
		t.Fatalf("fixture reps %d %d, want Raw and Zstd", es[0].Rep, es[1].Rep)
	}
	for i := range objs {
		body, err := npack.DecodeRecord(es[i], recs[i])
		if err != nil || body == nil || !bytes.Equal(body, objs[i].body) {
			t.Fatalf("valid record %d: %d bytes, %v", i, len(body), err)
		}
		n := len(objs[i].body)
		buf := bytes.Repeat([]byte{0xee}, n+2)
		body, err = npack.DecodeRecordInto(es[i], recs[i], buf[1:1:1+n])
		if err != nil || !bytes.Equal(body, objs[i].body) || buf[0] != 0xee || buf[n+1] != 0xee {
			t.Fatalf("valid record %d into a slot: %d bytes, guards %x %x, %v", i, len(body), buf[0], buf[n+1], err)
		}
		if n > 0 && &body[0] != &buf[1] {
			t.Errorf("record %d was decoded outside its slot", i)
		}
		if n > 0 {
			if _, err := npack.DecodeRecordInto(es[i], recs[i], buf[1:1:n]); !errors.Is(err, npack.ErrCorrupt) {
				t.Errorf("record %d into a slot one byte short: %v, want ErrCorrupt", i, err)
			}
		}
	}
	big := make([]byte, npack.ChunkSize+1)
	bad := map[string]func(e *npack.Entry, rec []byte) []byte{
		"another object id":        func(e *npack.Entry, rec []byte) []byte { e.OID = es[2].OID; return rec },
		"kind 0":                   func(e *npack.Entry, rec []byte) []byte { e.Kind = 0; return rec },
		"kind 5":                   func(e *npack.Entry, rec []byte) []byte { e.Kind = 5; return rec },
		"kind 7":                   func(e *npack.Entry, rec []byte) []byte { e.Kind = 7; return rec },
		"raw logical above stored": func(e *npack.Entry, rec []byte) []byte { *e = es[0]; e.Logical++; return recs[0] },
		"raw logical below stored": func(e *npack.Entry, rec []byte) []byte { *e = es[0]; e.Logical--; return recs[0] },
		"zstd stored 0":            func(e *npack.Entry, _ []byte) []byte { *e = es[1]; e.Stored = 0; return []byte{} },
		"zstd stored above logical": func(e *npack.Entry, rec []byte) []byte {
			*e = es[1]
			e.Logical = e.Stored - 1
			return recs[1]
		},
		"logical above a chunk": func(e *npack.Entry, _ []byte) []byte {
			*e = es[0]
			e.Logical, e.Stored = uint64(len(big)), uint64(len(big))
			return big
		},
		"concat": func(e *npack.Entry, rec []byte) []byte { e.Rep = npack.Concat; return rec },
		"delta":  func(e *npack.Entry, rec []byte) []byte { e.Rep = npack.Delta; return rec },
		"short":  func(e *npack.Entry, rec []byte) []byte { return rec[:len(rec)-1] },
		"long":   func(e *npack.Entry, rec []byte) []byte { return append(rec, 0) },
	}
	for name, f := range bad {
		for i := range 2 {
			e := es[i]
			rec := f(&e, bytes.Clone(recs[i]))
			e.Sum = sha256.Sum256(rec)
			if _, err := npack.DecodeRecord(e, rec); !errors.Is(err, npack.ErrCorrupt) {
				t.Errorf("%s on record %d: %v, want ErrCorrupt", name, i, err)
			}
			if _, err := npack.DecodeRecordInto(e, rec, make([]byte, 0, npack.ChunkSize)); !errors.Is(err, npack.ErrCorrupt) {
				t.Errorf("%s on record %d into a slot: %v, want ErrCorrupt", name, i, err)
			}
		}
	}
	e := es[1]
	e.Sum[0] ^= 1
	if _, err := npack.DecodeRecord(e, recs[1]); !errors.Is(err, npack.ErrCorrupt) {
		t.Errorf("a record of another sum: %v, want ErrCorrupt", err)
	}
}
