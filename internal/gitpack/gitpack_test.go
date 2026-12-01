package gitpack

import (
	"bytes"
	"compress/zlib"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"testing"
)

func TestBuildRoundTrip(t *testing.T) {
	t.Parallel()
	objs := []Object{{Blob, []byte("one")}, {Blob, []byte("two")}, {Blob, []byte("one")}, {Tree, nil}}
	pack, idx, names := Build(objs)
	p, err := NewPack(idx, bytes.NewReader(pack))
	if err != nil {
		t.Fatal(err)
	}
	if p.Count() != 3 || names[0] != names[2] {
		t.Fatalf("count = %d, names = %v", p.Count(), names)
	}
	if err := p.Verify(context.Background(), idx, pack); err != nil {
		t.Fatal(err)
	}
	for i, o := range objs {
		typ, data, err := p.Get(names[i])
		if err != nil || typ != o.Type || !bytes.Equal(data, o.Data) {
			t.Errorf("object %d: %v %v %q", i, err, typ, data)
		}
	}
	pack[20] ^= 1
	if err := p.Verify(context.Background(), idx, pack); err == nil {
		t.Error("corrupt pack verified")
	}
}

func TestVerifyRestoresReadState(t *testing.T) {
	t.Parallel()
	pack, idx, names := Build([]Object{{Blob, []byte("x")}})
	p, _ := NewPack(idx, bytes.NewReader(pack))
	ctx, cancel := context.WithCancel(context.Background())
	if err := p.Verify(ctx, idx, pack); err != nil {
		t.Fatal(err)
	}
	cancel()
	if p.CachedBytes() > maxCacheBytes {
		t.Errorf("cache holds %d bytes", p.CachedBytes())
	}
	if _, _, err := p.Get(names[0]); err != nil {
		t.Errorf("read after canceled verify: %v", err)
	}
}

func TestEntryBoundCoversTheStoredEntry(t *testing.T) {
	t.Parallel()
	rnd := rand.New(rand.NewPCG(1, 2))
	noise := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(rnd.Uint32())
		}
		return b
	}
	objs := []Object{{Blob, []byte("x")}, {Blob, noise(100)}, {Blob, noise(70000)}, {Blob, bytes.Repeat([]byte("line\n"), 9000)}}
	pack, _, _ := Build(objs)
	spans, err := Scan(pack)
	if err != nil {
		t.Fatal(err)
	}
	for _, sp := range spans {
		bound, ok := EntryBound(pack[sp.Off:])
		if !ok || bound < sp.End-sp.Off {
			t.Errorf("entry at %d: bound %d (%v) is below its length %d", sp.Off, bound, ok, sp.End-sp.Off)
		}
	}
	if _, ok := EntryBound(nil); ok {
		t.Error("an empty buffer has a bound")
	}
}

func TestAnEntryLongerThanItsBoundStillReads(t *testing.T) {
	t.Parallel()
	data := bytes.Repeat([]byte("a"), 200)
	var z bytes.Buffer
	zw := zlib.NewWriter(&z)
	for i := range data {
		_, _ = zw.Write(data[i : i+1])
		_ = zw.Flush()
	}
	_ = zw.Close()
	pack, idx, names := Build([]Object{{Blob, data}})
	spans, err := Scan(pack)
	if err != nil {
		t.Fatal(err)
	}
	sp := spans[0]
	forged := append(append(append([]byte{}, pack[:sp.Off+int64(sp.HdrLen)]...), z.Bytes()...), pack[sp.End:]...)
	p, err := NewPack(idx, bytes.NewReader(forged))
	if err != nil {
		t.Fatal(err)
	}
	if _, got, err := p.Get(names[0]); err != nil || !bytes.Equal(got, data) {
		t.Errorf("a stream of %d bytes for 200: %v", z.Len(), err)
	}
}

// A blob over MaxObjectBytes must stream whole and stay out of every in-memory read, while a tree of that size and a
// damaged stream fail.
func TestStreamReadsALargeBlobOnly(t *testing.T) {
	t.Parallel()
	big := bytes.Repeat([]byte("large "), MaxObjectBytes/6+1)
	pack, idx, names := Build([]Object{{Blob, big}})
	p, _ := NewPack(idx, bytes.NewReader(pack))
	typ, size, r, err := p.Stream(names[0])
	if err != nil {
		t.Fatal(err)
	}
	n, _, serr := p.Size(names[0])
	if got, err := io.ReadAll(r); err != nil || serr != nil || n != size || typ != Blob || size != int64(len(big)) || !bytes.Equal(got, big) {
		t.Errorf("stream: %v %v %d, equal %v", err, typ, size, bytes.Equal(got, big))
	}
	if _, _, err := p.Get(names[0]); !errors.Is(err, ErrTooLarge) {
		t.Errorf("get of a large blob: %v, want ErrTooLarge", err)
	}
	if _, err := parseHeaderMax([]byte{0xa0, 0x80, 0x80, 0x44}, 0, MaxLargeObjectBytes); !errors.Is(err, ErrTooLarge) {
		t.Errorf("header of a large tree: %v, want ErrTooLarge", err)
	}
	off, _ := p.Lookup(names[0])
	pack[off+200] ^= 0xff
	if _, _, r, err := p.Stream(names[0]); err == nil {
		if _, err = io.ReadAll(r); !errors.Is(err, ErrCorrupt) {
			t.Errorf("damaged stream: %v, want ErrCorrupt", err)
		}
	}
}
