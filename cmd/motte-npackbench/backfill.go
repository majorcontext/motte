package main

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/internal/bucket/fs"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/npack"
)

type BackfillStep struct {
	Chunk         string  `json:"chunk"`
	Files         int     `json:"files"`
	Commits       int     `json:"commits"`
	StoredZero    int     `json:"stored_zero"`
	ZeroBefore    int     `json:"zero_before"`
	ZeroAfter     int     `json:"zero_after"`
	Wrong         int     `json:"wrong"`
	AddMS         float64 `json:"add_ms"`
	AddCPUMS      float64 `json:"add_cpu_ms"`
	Pending       int     `json:"pending"`
	ResolverBytes int     `json:"resolver_bytes"`
	CompactMS     float64 `json:"compact_ms,omitempty"`
	RemoveMS      float64 `json:"remove_ms,omitempty"`
	RebuildMS     float64 `json:"rebuild_ms,omitempty"`
	TenHeapBytes  uint64  `json:"ten_heap_bytes,omitempty"`
	TenBytes      int     `json:"ten_resolver_bytes,omitempty"`
}

func chunkRanges(spec string) ([][2]int, error) {
	var out [][2]int
	for f := range strings.FieldsSeq(spec) {
		a, b, _ := strings.Cut(f, "-")
		lo, err1 := strconv.Atoi(a)
		hi, err2 := strconv.Atoi(b)
		if err1 != nil || err2 != nil || lo > hi {
			return nil, fmt.Errorf("chunk %q: want FIRST-LAST", f)
		}
		out = append(out, [2]int{lo, hi})
	}
	return out, nil
}

func Backfill(ctx context.Context, repo, work string, layers int, spec string) ([]BackfillStep, error) {
	chunks, err := chunkRanges(spec)
	if err != nil {
		return nil, err
	}
	truth, err := truthParents(repo)
	if err != nil {
		return nil, err
	}
	want := generations(truth, func(gitpack.SHA) bool { return true })
	root, err := fs.New(filepath.Join(work, "bucket"))
	if err != nil {
		return nil, err
	}
	b := root.Bucket("backfill")
	names, err := gitOut(repo, "", "rev-list", "--objects", "--no-walk", "HEAD")
	if err != nil {
		return nil, err
	}
	base := filepath.Join(work, "tip")
	out, err := gitOut(repo, names, "pack-objects", "-q", base)
	if err != nil {
		return nil, err
	}
	tipFiles := []gitPackFile{{pack: base + "-" + strings.TrimSpace(out) + ".pack", idx: base + "-" + strings.TrimSpace(out) + ".idx"}}
	packs, tip, err := rangePacks(repo, filepath.Join(work, "git"), layers, 60)
	if err != nil {
		return nil, err
	}
	var l npack.Layers
	res := npack.NewResolver(1 << 26)
	inTip := map[gitpack.SHA]bool{}
	var addTime, addCPU time.Duration
	write := func(key string, files []gitPackFile, tipLayer bool) (*npack.Pack, error) {
		p, err := writeLayer(ctx, b, key, l, res, func(add func(gitpack.Type, []byte) error) error {
			return eachObject(repo, files, func(s gitpack.SHA, k gitpack.Type, body []byte) error {
				if tipLayer {
					inTip[s] = true
				} else if inTip[s] {
					return nil
				}
				return add(k, body)
			})
		})
		if err != nil {
			return nil, err
		}
		l = append(npack.Layers{p}, l...)
		t0, c0 := time.Now(), cpuNow()
		err = res.Add(ctx, p)
		addTime, addCPU = addTime+time.Since(t0), addCPU+cpuNow()-c0
		return p, err
	}
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	if _, err := write("tip.mnp", tipFiles, true); err != nil {
		return nil, err
	}
	first, err := gensStep(ctx, l, res, tip, want, "depth 1")
	if err != nil {
		return nil, err
	}
	steps := []BackfillStep{first}
	for ci, c := range chunks {
		addTime, addCPU = 0, 0
		var files [][]gitPackFile
		var added []*npack.Pack
		for i := c[0]; i <= c[1] && i < len(packs); i++ {
			p, err := write(fmt.Sprintf("l%03d.mnp", i), packs[i], false)
			if err != nil {
				return nil, err
			}
			files, added = append(files, packs[i]), append(added, p)
		}
		s, err := gensStep(ctx, l, res, tip, want, fmt.Sprintf("%d-%d", c[0], c[1]))
		if err != nil {
			return nil, err
		}
		s.AddMS, s.AddCPUMS, s.Pending, s.ResolverBytes = ms(addTime), ms(addCPU), res.Pending(), res.Bytes()
		if ci == 0 && len(added) > 1 {
			t0 := time.Now()
			if _, err := write(fmt.Sprintf("c%03d.mnp", c[0]), slices.Concat(files...), false); err != nil {
				return nil, err
			}
			s.CompactMS = ms(time.Since(t0))
			t1 := time.Now()
			res.Remove(added...)
			s.RemoveMS = ms(time.Since(t1))
			l = slices.DeleteFunc(l, func(p *npack.Pack) bool { return slices.Contains(added, p) })
		}
		if ci == 0 || ci == len(chunks)-1 {
			if err := tenResolvers(ctx, l, &s); err != nil {
				return nil, err
			}
		}
		after, err := gensStep(ctx, l, res, tip, want, "")
		if err != nil {
			return nil, err
		}
		s.ZeroAfter, s.Wrong = after.ZeroBefore, s.Wrong+after.Wrong
		steps = append(steps, s)
	}
	return steps, nil
}

func tenResolvers(ctx context.Context, l npack.Layers, s *BackfillStep) error {
	var m0, m1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)
	ten := make([]*npack.Resolver, 10)
	for i := range ten {
		t0 := time.Now()
		ten[i] = npack.NewResolver(1 << 26)
		if err := ten[i].Add(ctx, l...); err != nil {
			return err
		}
		if i == 0 {
			s.RebuildMS = float64(time.Since(t0).Microseconds()) / 1000
		}
		s.TenBytes += ten[i].Bytes()
	}
	runtime.GC()
	runtime.ReadMemStats(&m1)
	s.TenHeapBytes = m1.HeapAlloc - min(m0.HeapAlloc, m1.HeapAlloc)
	runtime.KeepAlive(ten)
	return nil
}

func writeLayer(ctx context.Context, b bucket.Store, key string, l npack.Layers, res *npack.Resolver, each func(func(gitpack.Type, []byte) error) error) (*npack.Pack, error) {
	pr, pw := io.Pipe()
	var info npack.Info
	go func() {
		gen := func(s gitpack.SHA) uint32 { return effective(ctx, l, res, s) }
		w := npack.NewWriter(pw, npack.WriterOptions{Generation: gen})
		err := each(func(k gitpack.Type, body []byte) error { _, err := w.Add(k, body); return err })
		if err == nil {
			info, err = w.Close()
		}
		pw.CloseWithError(err)
	}()
	if _, err := b.CreateFrom(ctx, key, pr); err != nil {
		return nil, err
	}
	return npack.Open(ctx, KeySource{B: b, Key: key, Len: info.Length}, info.TrailerSHA256, npack.Options{})
}

func effective(ctx context.Context, l npack.Layers, res *npack.Resolver, s gitpack.SHA) uint32 {
	if c, _, _ := l.Commit(ctx, s); c.Gen != 0 {
		return c.Gen
	}
	return res.Generation(s)
}

func gensStep(ctx context.Context, l npack.Layers, res *npack.Resolver, tip gitpack.SHA, want map[gitpack.SHA]uint32, chunk string) (BackfillStep, error) {
	s := BackfillStep{Chunk: chunk, Files: len(l)}
	seen, _, err := leanWalk(ctx, l, tip, 1<<30)
	if err != nil {
		return s, err
	}
	for c := range seen {
		got, ok, err := l.Commit(ctx, c)
		if err != nil {
			return s, err
		}
		if !ok {
			continue
		}
		s.Commits++
		if got.Gen == 0 {
			s.StoredZero++
		}
		switch g := effective(ctx, l, res, c); {
		case g == 0:
			s.ZeroBefore++
		case g != want[c]:
			s.Wrong++
		}
	}
	return s, nil
}
