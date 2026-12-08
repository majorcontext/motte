package npack_test

import (
	"bytes"
	"fmt"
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
	commit := func(i int, parents ...gitpack.SHA) obj {
		b := fmt.Appendf(nil, "tree %s\n", gitpack.Hash(gitpack.Tree, nil))
		for _, p := range parents {
			b = fmt.Appendf(b, "parent %s\n", p)
		}
		return obj{gitpack.Commit, fmt.Appendf(b, "author a <a> 1 +0000\ncommitter a <a> %d +0000\n\nm\n", i)}
	}
	var chain, merges []obj
	var tip gitpack.SHA
	for i := range 20000 {
		chain = append(chain, commit(i, tip))
		tip = gitpack.Hash(gitpack.Commit, chain[i].body)
	}
	for i := range 2000 {
		ps := make([]gitpack.SHA, 64)
		for j := range ps {
			ps[j] = gitpack.SHA{byte(i), byte(i >> 8), byte(j), 1}
		}
		merges = append(merges, commit(i, ps...))
	}
	merges = append(merges, commit(-1, make([]gitpack.SHA, npack.MaxParents+50)...))
	syn := synthetic()
	largest := []obj{noise(npack.ChunkSize), {gitpack.Blob, bytes.Repeat([]byte("y"), npack.ChunkSize)}}
	for i, objs := range [][]obj{syn, tiny, append(append(syn, syn...), syn[3]), uneven, largest, {{gitpack.Blob, nil}}, chain, merges} {
		var p npack.Plan
		for _, o := range objs {
			p.Add(o.kind, int64(len(o.body)))
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		buf := bytes.NewBuffer(make([]byte, 0, p.FileBytes()))
		w := npack.NewWriter(buf, npack.WriterOptions{Plan: &p})
		for _, o := range objs {
			if _, err := w.Add(o.kind, o.body); err != nil {
				t.Fatal(err)
			}
		}
		info, err := w.Close()
		runtime.ReadMemStats(&after)
		if got := int64(after.TotalAlloc - before.TotalAlloc); err != nil || i > 0 && got > p.WriteBytes()+raceEntryBytes*int64(info.Objects) {
			t.Errorf("write %d allocated %d bytes, plan %d, %v", i, got, p.WriteBytes(), err)
		}
		if info.Objects > p.Entries() || info.Length > p.FileBytes() || i == 3 && p.Entries() != 12 || i >= 6 && info.GraphLen == 0 {
			t.Errorf("write %d: %d entries, %d bytes and a graph of %d, plan %d and %d", i, info.Objects, info.Length, info.GraphLen, p.Entries(), p.FileBytes())
		}
	}
}
