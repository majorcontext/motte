package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/npack"
	"github.com/majorcontext/motte/internal/store"
)

type treeEntry struct {
	mode string
	oid  gitpack.SHA
}

func parseTree(b []byte) ([]treeEntry, error) {
	var out []treeEntry
	for len(b) > 0 {
		sp := bytes.IndexByte(b, ' ')
		nul := bytes.IndexByte(b, 0)
		if sp < 0 || nul < sp || len(b) < nul+21 {
			return nil, errors.New("bad tree")
		}
		out = append(out, treeEntry{mode: string(b[:sp]), oid: gitpack.SHA(b[nul+1 : nul+21])})
		b = b[nul+21:]
	}
	return out, nil
}

func isFile(mode string) bool { return mode != "40000" && mode != "040000" && mode != "160000" }

func parents(b []byte) []gitpack.SHA {
	var out []gitpack.SHA
	for line := range strings.SplitSeq(string(b), "\n") {
		if line == "" {
			break
		}
		if h, ok := strings.CutPrefix(line, "parent "); ok {
			if s, err := gitpack.ParseSHA(h); err == nil {
				out = append(out, s)
			}
		}
	}
	return out
}

func entryBucket(n int) string {
	switch {
	case n <= 32:
		return "dir<=32"
	case n >= 500 && n <= 4000:
		return "dir~1k"
	case n >= 50000:
		return "dir~100k"
	}
	return ""
}

func (w *World) Listings(ctx context.Context, n int) error {
	d := w.P.Dataset
	var trees []Ref
	for _, o := range d.Objects {
		if o.Kind == gitpack.Tree {
			trees = append(trees, o)
		}
	}
	slices.SortFunc(trees, func(a, b Ref) int { return bytes.Compare(a.OID[:], b.OID[:]) })
	byBucket := map[string][]Ref{}
	w.Sim.Probe.Off(true)
	l, err := d.OpenNative(ctx, w.Sim, NewNativeCaches(), len(d.Native))
	if err != nil {
		return err
	}
	r := rand.New(rand.NewPCG(w.Seed, 7))
	for _, i := range r.Perm(len(trees)) {
		t := trees[i]
		if t.Size < 200 && len(byBucket["dir<=32"]) >= 200 || t.Size < 10000 && t.Size >= 200 {
			continue
		}
		_, body, err := l.Object(ctx, t.OID, 1<<30)
		if err != nil {
			return err
		}
		es, err := parseTree(body)
		if err != nil {
			return err
		}
		if b := entryBucket(len(es)); b != "" && len(byBucket[b]) < 200 {
			byBucket[b] = append(byBucket[b], t)
		}
	}
	w.Sim.Probe.Off(false)
	for _, b := range []string{"dir<=32", "dir~1k", "dir~100k"} {
		pool := byBucket[b]
		if len(pool) == 0 {
			continue
		}
		base := Cell{Dataset: d.Name, Layers: d.Layers, Op: "list+sizes " + b, State: "cold", Note: fmt.Sprintf("%d distinct trees", len(pool))}
		c := base
		c.Impl = "current"
		var svc *store.Service
		w.run(c, n, func(int) error { svc = w.fresh(); return nil }, func(i int) (int64, error) {
			t := pool[i%len(pool)]
			calls := 0
			out, err := svc.TreeBulk(ctx, benchRepo, t.OID, 1<<20, func(int64) error {
				if calls++; calls > 1 {
					return store.ErrBulkStop
				}
				return nil
			})
			if err == nil && len(out) == 0 {
				err = errors.New("no tree")
			}
			return t.Size, err
		})
		c = base
		c.Impl = "native"
		w.run(c, n, nil, func(i int) (int64, error) {
			nl, err := d.OpenNative(ctx, w.Sim, NewNativeCaches(), len(d.Native))
			if err != nil {
				return 0, err
			}
			t := pool[i%len(pool)]
			_, body, err := nl.Object(ctx, t.OID, 1<<30)
			if err != nil {
				return 0, err
			}
			es, err := parseTree(body)
			if err != nil {
				return 0, err
			}
			var files []gitpack.SHA
			for _, e := range es {
				if isFile(e.mode) {
					files = append(files, e.oid)
				}
			}
			st, err := nl.StatMany(ctx, files)
			for j := range st {
				if err == nil && !st[j].Found {
					err = fmt.Errorf("size of %s not found", files[j])
				}
			}
			return t.Size, err
		})
	}
	return nil
}

type walker interface {
	parents(ctx context.Context, c gitpack.SHA) ([]gitpack.SHA, error)
}

type curWalker struct{ r *store.Reader }

func (c curWalker) parents(ctx context.Context, s gitpack.SHA) ([]gitpack.SHA, error) {
	_, ps, _, ok, err := c.r.GraphCommit(ctx, s)
	if err != nil || ok {
		return ps, err
	}
	_, b, err := c.r.Get(ctx, s)
	return parents(b), err
}

type natWalker struct{ l npack.Layers }

func (n natWalker) parents(ctx context.Context, s gitpack.SHA) ([]gitpack.SHA, error) {
	_, b, err := n.l.Object(ctx, s, 1<<24)
	return parents(b), err
}

type walkResult struct {
	order []gitpack.SHA
	par   map[gitpack.SHA][]gitpack.SHA
}

func walk(ctx context.Context, wk walker, start gitpack.SHA, limit int) (walkResult, error) {
	res := walkResult{par: map[gitpack.SHA][]gitpack.SHA{}}
	seen := map[gitpack.SHA]bool{start: true}
	frontier := []gitpack.SHA{start}
	var mu sync.Mutex
	for len(frontier) > 0 && len(res.order) < limit {
		frontier = frontier[:min(len(frontier), limit-len(res.order))]
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(16)
		for _, c := range frontier {
			g.Go(func() error {
				ps, err := wk.parents(gctx, c)
				if errors.Is(err, npack.ErrNotFound) || errors.Is(err, store.ErrNotFound) {
					ps, err = nil, nil
					mu.Lock()
					res.par[c] = nil
					mu.Unlock()
					return nil
				}
				mu.Lock()
				res.par[c] = ps
				mu.Unlock()
				return err
			})
		}
		if err := g.Wait(); err != nil {
			return res, err
		}
		var next []gitpack.SHA
		for _, c := range frontier {
			res.order = append(res.order, c)
			for _, p := range res.par[c] {
				if !seen[p] {
					seen[p] = true
					next = append(next, p)
				}
			}
		}
		frontier = next
	}
	return res, nil
}

func generations(par map[gitpack.SHA][]gitpack.SHA, present func(gitpack.SHA) bool) map[gitpack.SHA]uint32 {
	gen := map[gitpack.SHA]uint32{}
	var visit func(gitpack.SHA) uint32
	visit = func(c gitpack.SHA) uint32 {
		if g, ok := gen[c]; ok {
			return g
		}
		ps, ok := par[c]
		if !ok || !present(c) {
			gen[c] = 0
			return 0
		}
		gen[c] = 0
		g := uint32(1)
		for _, p := range ps {
			pg := visit(p)
			if pg == 0 {
				return 0
			}
			g = max(g, pg+1)
		}
		gen[c] = g
		return g
	}
	for c := range par {
		visit(c)
	}
	return gen
}

func cpuNow() time.Duration {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

func (w *World) Walks(ctx context.Context, sizes []int, reps int) error {
	d := w.P.Dataset
	for _, size := range sizes {
		for _, impl := range []string{"current", "native"} {
			c := Cell{Dataset: d.Name, Layers: d.Layers, Impl: impl, Op: fmt.Sprintf("walk %d", size), State: "cold"}
			var wk walker
			var cpu time.Duration
			var got int
			c = w.run(c, reps, func(int) error {
				if impl == "current" {
					r, err := w.fresh().Reader(ctx, benchRepo)
					wk = curWalker{r}
					return err
				}
				l, err := d.OpenNative(ctx, w.Sim, NewNativeCaches(), len(d.Native))
				wk = natWalker{l}
				return err
			}, func(i int) (int64, error) {
				t0 := cpuNow()
				res, err := walk(ctx, wk, d.Tip, size)
				cpu += cpuNow() - t0
				got = len(res.order)
				return 0, err
			})
			w.Cells[len(w.Cells)-1].Note = fmt.Sprintf("commits %d, commits/s(virtual) %.0f, cpu/commit %.1fus",
				got, float64(got)/(c.LatMS.P50/1000), float64(cpu.Microseconds())/float64(max(reps, 1)*max(got, 1)))
		}
	}
	return nil
}

func (w *World) Generations(ctx context.Context, truth map[gitpack.SHA][]gitpack.SHA) (string, error) {
	d := w.P.Dataset
	w.Sim.Probe.Off(true)
	defer w.Sim.Probe.Off(false)
	want := generations(truth, func(gitpack.SHA) bool { return true })
	var lines []string
	for _, keep := range []int{max(1, len(d.Native)/2), len(d.Native)} {
		l, err := d.OpenNative(ctx, w.Sim, NewNativeCaches(), keep)
		if err != nil {
			return "", err
		}
		res, err := walk(ctx, natWalker{l}, d.Tip, len(truth)+1)
		if err != nil {
			return "", err
		}
		present := func(s gitpack.SHA) bool { _, _, err := l.Lookup(ctx, s); return err == nil }
		got := generations(res.par, present)
		known, wrong := 0, 0
		for c, g := range got {
			if g == 0 {
				continue
			}
			known++
			if want[c] != g {
				wrong++
			}
		}
		lines = append(lines, fmt.Sprintf("newest %d of %d layers: %d commits walked, %d with known generation, %d wrong",
			keep, len(d.Native), len(res.order), known, wrong))
	}
	return strings.Join(lines, "; "), nil
}
