package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/majorcontext/motte/internal/bucket/mem"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/npack"
)

type LargeRow struct {
	Corpus      string  `json:"corpus"`
	Edit        string  `json:"edit"`
	MiB         float64 `json:"mib"`
	StoredMiB   float64 `json:"new_revision_stored_mib"`
	ChunkReuse  float64 `json:"chunk_reuse"`
	IngestMBps  float64 `json:"ingest_mb_per_cpu_s"`
	FirstByte   Dist    `json:"first_byte_ms"`
	FirstGETs   float64 `json:"first_byte_gets_p50"`
	FirstDepth  float64 `json:"first_byte_depth_p50"`
	ColdFilter  Dist    `json:"first_byte_cold_filter_ms"`
	ColdGETs    float64 `json:"first_byte_cold_filter_gets_p50"`
	ColdDepth   float64 `json:"first_byte_cold_filter_depth_p50"`
	Random4K    Dist    `json:"random_4k_ms"`
	Amplify4K   float64 `json:"random_4k_fetched_over_useful_p50"`
	CodecOnlyMS float64 `json:"full_read_cpu_ms,omitempty"`
}

func corpus(src, name string, size int, r *rand.Rand) ([]byte, error) {
	switch name {
	case "source":
		out, err := gitOut(src, "", "ls-tree", "-r", "HEAD", "src/runtime")
		if err != nil {
			return nil, err
		}
		var b []byte
		for line := range strings.SplitSeq(out, "\n") {
			f := strings.Fields(line)
			if len(f) == 4 && strings.HasSuffix(f[3], ".go") && len(b) < size {
				blob, err := exec.Command("git", "-C", src, "cat-file", "blob", f[2]).Output()
				if err != nil {
					return nil, err
				}
				b = append(b, blob...)
			}
		}
		return b[:min(len(b), size)], nil
	case "generated-text":
		var b bytes.Buffer
		for b.Len() < size {
			fmt.Fprintf(&b, "%d,%s,%d.%02d,%x\n", r.IntN(1e9), []string{"alpha", "beta", "gamma", "delta"}[r.IntN(4)], r.IntN(1e5), r.IntN(100), r.Uint64())
		}
		return b.Bytes()[:size], nil
	case "archive":
		return exec.Command("git", "-C", src, "archive", "--format=tar.gz", "HEAD", "src/net").Output()
	case "binary":
		exe, err := os.Executable()
		if err != nil {
			return nil, err
		}
		return os.ReadFile(exe)
	default:
		b := make([]byte, size)
		for i := 0; i < size; i += 8 {
			if i/(1<<20)%2 == 0 {
				v := r.Uint64()
				for j := 0; j < 8 && i+j < size; j++ {
					b[i+j] = byte(v >> (8 * j))
				}
			} else {
				copy(b[i:], "text row")
			}
		}
		return b, nil
	}
}

func insert(b []byte, at int, r *rand.Rand) []byte {
	ins := make([]byte, 100)
	for i := range ins {
		ins[i] = byte('a' + r.IntN(26))
	}
	return append(append(append([]byte{}, b[:at]...), ins...), b[at:]...)
}

func LargeFiles(t *testing.T, src string, seed uint64, reps int, bubble func(*testing.T, func(*testing.T))) ([]LargeRow, error) {
	r := rand.New(rand.NewPCG(seed, 3))
	specs := []struct {
		name string
		size int
	}{{"source", 8 << 20}, {"generated-text", 16 << 20}, {"archive", 0}, {"binary", 0}, {"mixed-256MiB", 256 << 20}, {"mixed-1GiB-codec-only", 1 << 30}}
	var rows []LargeRow
	for _, sp := range specs {
		rev1, err := corpus(src, sp.name, sp.size, r)
		if err != nil {
			return nil, err
		}
		for _, edit := range []string{"start", "middle", "end"} {
			at := map[string]int{"start": 0, "middle": len(rev1) / 2, "end": len(rev1)}[edit]
			row, err := largeRow(t, sp.name, edit, rev1, insert(rev1, at, r), seed, reps, bubble)
			if err != nil {
				return nil, fmt.Errorf("%s %s: %w", sp.name, edit, err)
			}
			rows = append(rows, row)
			fmt.Fprintf(os.Stderr, "large %s %s: %+v\n", sp.name, edit, row)
		}
	}
	return rows, nil
}

func largeRow(t *testing.T, name, edit string, rev1, rev2 []byte, seed uint64, reps int, bubble func(*testing.T, func(*testing.T))) (LargeRow, error) {
	row := LargeRow{Corpus: name, Edit: edit, MiB: float64(len(rev2)) / (1 << 20)}
	var a, b bytes.Buffer
	wa := npack.NewWriter(&a, npack.WriterOptions{})
	if _, err := wa.Add(gitpack.Blob, rev1); err != nil {
		return row, err
	}
	ia, err := wa.Close()
	if err != nil {
		return row, err
	}
	old := map[gitpack.SHA]bool{}
	for c := range bytesChunks(rev1) {
		old[gitpack.Hash(gitpack.Blob, c)] = true
	}
	reused, total := 0, 0
	for c := range bytesChunks(rev2) {
		total++
		if old[gitpack.Hash(gitpack.Blob, c)] {
			reused++
		}
	}
	row.ChunkReuse = float64(reused) / float64(total)
	t0 := cpuNow()
	wb := npack.NewWriter(&b, npack.WriterOptions{Have: func(s gitpack.SHA) bool { return old[s] }})
	oid, err := wb.Add(gitpack.Blob, rev2)
	if err != nil {
		return row, err
	}
	ib, err := wb.Close()
	if err != nil {
		return row, err
	}
	row.IngestMBps = float64(len(rev2)) / 1e6 / max((cpuNow()-t0).Seconds(), 1e-9)
	row.StoredMiB = float64(ib.Length) / (1 << 20)
	if strings.HasSuffix(name, "codec-only") {
		l := npack.Layers{mustOpen(npack.Bytes(b.Bytes()), ib), mustOpen(npack.Bytes(a.Bytes()), ia)}
		t1 := cpuNow()
		_, body, err := l.Object(context.Background(), oid, 2<<30)
		if err != nil || !bytes.Equal(body, rev2) {
			return row, fmt.Errorf("1 GiB round trip: %v", err)
		}
		row.CodecOnlyMS = float64((cpuNow() - t1).Milliseconds())
		return row, nil
	}
	var runErr error
	bubble(t, func(t *testing.T) {
		runErr = largeReads(t.Context(), &row, a.Bytes(), b.Bytes(), ia, ib, oid, rev2, seed, reps)
	})
	return row, runErr
}

func largeReads(ctx context.Context, row *LargeRow, a, b []byte, ia, ib npack.Info, oid gitpack.SHA, rev2 []byte, seed uint64, reps int) error {
	st := mem.New()
	_, err1 := st.Create(ctx, "a", a)
	_, err2 := st.Create(ctx, "b", b)
	if err := errorsJoin(err1, err2); err != nil {
		return err
	}
	m := BucketModel
	m.Seed = seed
	sim := NewSimBucket(st, m)
	var first, cold, rand4k, gets, depth, cgets, cdepth, amp []float64
	rr := rand.New(rand.NewPCG(seed, 11))
	open := func(held bool) (npack.Layers, error) {
		sim.Probe.Off(true)
		defer sim.Probe.Off(false)
		caches := NewNativeCaches()
		la, err1 := npack.Open(ctx, KeySource{B: sim, Key: "a", Len: ia.Length, Cache: caches.Ranges}, ia.TrailerSHA256, npack.Options{Pages: caches.Pages})
		lb, err2 := npack.Open(ctx, KeySource{B: sim, Key: "b", Len: ib.Length, Cache: caches.Ranges}, ib.TrailerSHA256, npack.Options{Pages: caches.Pages})
		if err := errorsJoin(err1, err2); err != nil {
			return nil, err
		}
		l := npack.Layers{lb, la}
		if !held {
			return l, nil
		}
		if _, _, err := l.Lookup(ctx, gitpack.SHA{}); !errors.Is(err, npack.ErrNotFound) {
			return nil, fmt.Errorf("filter load: %v", err)
		}
		return l, nil
	}
	firstByte := func(held bool, sample uint64) (float64, float64, float64, npack.Layers, error) {
		l, err := open(held)
		if err != nil {
			return 0, 0, 0, nil, err
		}
		sim.Probe.Reset(sample)
		t0 := time.Now()
		if _, err := l.ReadAt(ctx, oid, 0, 1); err != nil {
			return 0, 0, 0, nil, err
		}
		g, _, d := sim.Probe.Counts()
		return float64(time.Since(t0)) / 1e6, float64(g), float64(d), l, nil
	}
	for i := range reps {
		ms, g, d, _, err := firstByte(false, uint64(3*i))
		if err != nil {
			return err
		}
		cold, cgets, cdepth = append(cold, ms), append(cgets, g), append(cdepth, d)
		ms, g, d, l, err := firstByte(true, uint64(3*i+1))
		if err != nil {
			return err
		}
		first, gets, depth = append(first, ms), append(gets, g), append(depth, d)
		off := rr.Int64N(int64(len(rev2)) - 4096)
		sim.Probe.Reset(uint64(3*i + 2))
		t0 := time.Now()
		got, err := l.ReadAt(ctx, oid, off, 4096)
		if err != nil || !bytes.Equal(got, rev2[off:off+4096]) {
			return fmt.Errorf("random read: %v", err)
		}
		rand4k = append(rand4k, float64(time.Since(t0))/1e6)
		_, by, _ := sim.Probe.Counts()
		amp = append(amp, float64(by)/4096)
	}
	row.ColdFilter, row.ColdGETs, row.ColdDepth = dist(cold, seed), dist(cgets, seed).P50, dist(cdepth, seed).P50
	row.FirstByte, row.Random4K = dist(first, seed), dist(rand4k, seed)
	row.FirstGETs, row.FirstDepth, row.Amplify4K = dist(gets, seed).P50, dist(depth, seed).P50, dist(amp, seed).P50
	return nil
}

func bytesChunks(b []byte) func(func([]byte) bool) {
	return func(yield func([]byte) bool) {
		for len(b) > 0 {
			n := min(len(b), npack.ChunkSize)
			if !yield(b[:n]) {
				return
			}
			b = b[n:]
		}
	}
}

func mustOpen(b npack.Bytes, info npack.Info) *npack.Pack {
	p, err := npack.Open(context.Background(), b, info.TrailerSHA256, npack.Options{})
	if err != nil {
		panic(err)
	}
	return p
}
