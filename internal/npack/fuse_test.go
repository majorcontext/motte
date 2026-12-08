package npack

import (
	"bytes"
	"math/rand/v2"
	"runtime"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
)

func TestFuseHasNoFalseNegativesAndFewFalsePositives(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(3, 4))
	for _, n := range []int{1, 2, 3, 10, 1000, 200000} {
		keys := make([]uint64, n)
		for i := range keys {
			keys[i] = r.Uint64()
		}
		f, err := parseFuse(buildFuse(keys, fuseAttempts))
		if err != nil {
			t.Fatalf("n %d: %v", n, err)
		}
		for _, k := range keys {
			if !f.contains(k) {
				t.Fatalf("n %d: key %x missing", n, k)
			}
		}
		fp := 0
		for range 100000 {
			if f.contains(r.Uint64()) {
				fp++
			}
		}
		if fp > 1000 || n >= 100000 && float64(len(f.fp)) > 1.2*float64(n) {
			t.Errorf("n %d: %d false positives in 100000, %d bytes", n, fp, len(f.fp))
		}
	}
}

func TestAFilterThatDoesNotBuildLeavesNoFilter(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	w := NewWriter(&buf, WriterOptions{})
	w.attempt = 0
	oid, err := w.Add(gitpack.Blob, []byte("held"))
	if err != nil {
		t.Fatal(err)
	}
	info, err := w.Close()
	if err != nil || info.FilterLen != 0 {
		t.Fatalf("filter %d, err %v", info.FilterLen, err)
	}
	p, err := Open(t.Context(), Bytes(buf.Bytes()), info.TrailerSHA256, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.LoadFilter(t.Context()); err != nil || p.FilterBytes() != 0 {
		t.Fatalf("filter %d, err %v", p.FilterBytes(), err)
	}
	if _, body, err := (Layers{p}).Object(t.Context(), oid, 1<<20); err != nil || string(body) != "held" {
		t.Fatalf("read %q, %v", body, err)
	}
}

func TestTheCodecsStayInsideTheirTerm(t *testing.T) {
	in, out := make([]byte, ChunkSize), make([][]byte, 5)
	for i := range in[:ChunkSize/2] {
		in[i] = byte(i * 7919 >> 3)
	}
	frame := encoder.EncodeAll(in, nil)
	for i := range out {
		out[i] = make([]byte, 0, ChunkSize+ChunkSize/64)
	}
	var m runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m)
	before, enc, dec := m.HeapInuse, newEncoder(), newDecoder()
	start, done := make(chan struct{}), make(chan error, len(out))
	for i := range out {
		go func() {
			<-start
			var err error
			if i == 0 {
				_ = enc.EncodeAll(in, out[i][:0])
			} else {
				_, err = dec.DecodeAll(frame, out[i][:0])
			}
			done <- err
		}()
	}
	close(start)
	for range out {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&m)
	if grew := int64(m.HeapInuse) - int64(before); grew > CodecBytes {
		t.Errorf("the codecs keep %d bytes, term %d", grew, CodecBytes)
	}
	runtime.KeepAlive(enc)
	runtime.KeepAlive(dec)
}
