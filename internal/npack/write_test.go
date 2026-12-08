package npack_test

import (
	"bytes"
	"math/rand/v2"
	"runtime"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/npack"
)

func TestAWriteStaysInsideItsPlan(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 8))
	noise := func(n int) obj {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		return obj{gitpack.Blob, b}
	}
	var tiny, uneven []obj
	for range 20000 {
		tiny = append(tiny, noise(40))
	}
	for range 4 {
		uneven = append(uneven, noise(npack.ChunkSize+1))
	}
	syn := synthetic()
	largest := []obj{noise(npack.ChunkSize), {gitpack.Blob, bytes.Repeat([]byte("y"), npack.ChunkSize)}}
	for i, objs := range [][]obj{syn, tiny, append(append(syn, syn...), syn[3]), uneven, largest, {{gitpack.Blob, nil}}} {
		var p npack.Plan
		for _, o := range objs {
			p.Add(int64(len(o.body)))
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		buf := bytes.NewBuffer(make([]byte, 0, p.FileBytes()))
		w := npack.NewWriter(buf, npack.WriterOptions{NoGraph: true, Plan: &p})
		for _, o := range objs {
			if _, err := w.Add(o.kind, o.body); err != nil {
				t.Fatal(err)
			}
		}
		info, err := w.Close()
		runtime.ReadMemStats(&after)
		if got := int64(after.TotalAlloc - before.TotalAlloc); err != nil || i > 0 && got > p.WriteBytes() {
			t.Errorf("write %d allocated %d bytes, plan %d, %v", i, got, p.WriteBytes(), err)
		}
		if info.Objects > p.Entries() || info.Length > p.FileBytes() || i == 3 && p.Entries() != 12 {
			t.Errorf("write %d: %d entries and %d bytes, plan %d and %d", i, info.Objects, info.Length, p.Entries(), p.FileBytes())
		}
	}
}
