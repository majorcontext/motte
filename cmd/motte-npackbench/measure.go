package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/bucket/fs"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/npack"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta/sqlite"
)

var benchRepo = store.Repo{Prefix: "native", Path: "repo_bench"}

type Prepared struct {
	Dir     string
	Dataset *Dataset
	Bucket  bucket.Store
}

func Prepare(ctx context.Context, name, repo, dir string, layers int, maintain bool) (*Prepared, error) {
	root, err := fs.New(filepath.Join(dir, "bucket"))
	if err != nil {
		return nil, err
	}
	b := root.Bucket("bench")
	p := &Prepared{Dir: dir, Bucket: b}
	meta := filepath.Join(dir, "meta.db")
	if raw, err := os.ReadFile(filepath.Join(dir, "dataset.json")); err == nil {
		p.Dataset = &Dataset{}
		if err := json.Unmarshal(raw, p.Dataset); err != nil {
			return nil, err
		}
		return p, p.Dataset.loadObjects(filepath.Join(dir, "objects.bin"))
	}
	if p.Dataset, err = BuildDataset(ctx, name, repo, dir, layers, b, func(i int) string { return fmt.Sprintf("native/%s/l%03d.mnp", name, i) }); err != nil {
		return nil, err
	}
	m, err := sqlite.Open(ctx, meta)
	if err != nil {
		return nil, err
	}
	defer m.Close()
	svc := store.New(b, m)
	defer svc.StopKept()
	if err := p.Dataset.Import(ctx, svc, benchRepo); err != nil {
		return nil, err
	}
	for i := 0; maintain && i < 50; i++ {
		before, _ := m.Manifest(ctx, benchRepo.String())
		if err := svc.Maintain(ctx, benchRepo); err != nil {
			return nil, err
		}
		if after, _ := m.Manifest(ctx, benchRepo.String()); after.Generation == before.Generation {
			break
		}
	}
	man, err := m.Manifest(ctx, benchRepo.String())
	if err != nil {
		return nil, err
	}
	mf, err := midx.DecodeManifest(man.Body)
	if err != nil {
		return nil, err
	}
	p.Dataset.Current = len(mf.Layers)
	if err := p.Dataset.saveObjects(filepath.Join(dir, "objects.bin")); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(p.Dataset)
	if err != nil {
		return nil, err
	}
	return p, os.WriteFile(filepath.Join(dir, "dataset.json"), raw, 0o644)
}

type World struct {
	P     *Prepared
	Sim   *SimBucket
	Meta  *sqlite.Store
	Seed  uint64
	Cells []Cell
	cur   *store.Service
}

func Enter(ctx context.Context, p *Prepared, m Model) (*World, error) {
	meta, err := sqlite.Open(ctx, filepath.Join(p.Dir, "meta.db"))
	if err != nil {
		return nil, err
	}
	return &World{P: p, Sim: NewSimBucket(p.Bucket, m), Meta: meta, Seed: m.Seed}, nil
}

func (w *World) Close() {
	if w.cur != nil {
		w.cur.StopKept()
	}
	_ = w.Meta.Close()
}

func (w *World) fresh() *store.Service { return store.New(w.Sim, w.Meta) }

func (w *World) steady() *store.Service {
	if w.cur == nil {
		w.cur = w.fresh()
	}
	return w.cur
}

func (w *World) run(c Cell, n int, prep func(i int) error, op func(i int) (int64, error)) Cell {
	var ss []Sample
	errs := 0
	for i := range n {
		if prep != nil {
			w.Sim.Probe.Off(true)
			err := prep(i)
			w.Sim.Probe.Off(false)
			if err != nil {
				errs++
				continue
			}
		}
		w.Sim.Probe.Reset(uint64(i))
		t0 := time.Now()
		useful, err := op(i)
		lat := time.Since(t0)
		if err != nil {
			errs++
			continue
		}
		gets, bytes, depth := w.Sim.Probe.Counts()
		ss = append(ss, Sample{Lat: lat, GETs: gets, Bytes: bytes, Useful: useful, Depth: depth})
	}
	c.Seed = w.Seed
	c.CurL = w.P.Dataset.Current
	c = summarize(c, ss, errs)
	fmt.Fprintf(os.Stderr, "cell %s %s %s %s: n=%d errors=%d p50=%.1fms\n", c.Impl, c.Op, c.State, c.Dataset, c.N, c.Errors, c.LatMS.P50)
	w.Cells = append(w.Cells, c)
	return c
}

func randomSHA(r *rand.Rand) gitpack.SHA {
	var s gitpack.SHA
	for i := range s {
		s[i] = byte(r.Uint32())
	}
	return s
}

func (w *World) Lookups(ctx context.Context, n, coldN int) error {
	d := w.P.Dataset
	base := Cell{Dataset: d.Name, Layers: d.Layers}
	pick := func(i int) Ref { return d.Pick(rand.New(rand.NewPCG(w.Seed, uint64(i))), 0) }
	absent := func(i int) gitpack.SHA { return randomSHA(rand.New(rand.NewPCG(w.Seed^0xabcdef, uint64(i)))) }

	var svc *store.Service
	count := func(state string) int {
		if state == "cold" {
			return coldN
		}
		return n
	}
	cur := func(state, op string, prep func(i int) error, f func(i int) (int64, error)) {
		c := base
		c.Impl, c.Op, c.State = "current", op, state
		w.run(c, count(state), prep, f)
	}
	get := func(i int) (int64, error) {
		o := pick(i)
		_, b, err := svc.Get(ctx, benchRepo, o.OID)
		return int64(len(b)), err
	}
	has := func(i int) (int64, error) {
		ok, err := svc.Has(ctx, benchRepo, []gitpack.SHA{absent(i)})
		if err == nil && ok[0] {
			err = errors.New("random name present")
		}
		return 0, err
	}
	coldSvc := func(int) error { svc = w.fresh(); return nil }
	cur("cold", "present", coldSvc, get)
	cur("cold", "absent", coldSvc, has)
	svc = w.steady()
	for i := range 64 {
		_, _ = get(n + i)
	}
	cur("steady", "present", nil, get)
	cur("steady", "absent", nil, has)
	cur("warm", "present", func(i int) error { _, err := get(i); return err }, get)

	var l npack.Layers
	caches := NewNativeCaches()
	nat := func(state, op string, prep func(i int) error, f func(i int) (int64, error)) {
		c := base
		c.Impl, c.Op, c.State = "native", op, state
		c = w.run(c, count(state), prep, f)
		w.Cells[len(w.Cells)-1].CacheMB = float64(caches.Bytes()+int64(dirBytes(l))) / (1 << 20)
	}
	nget := func(i int) (int64, error) {
		o := pick(i)
		_, b, err := l.Object(ctx, o.OID, 1<<30)
		return int64(len(b)), err
	}
	nabs := func(i int) (int64, error) {
		_, _, err := l.Lookup(ctx, absent(i))
		if errors.Is(err, npack.ErrNotFound) {
			return 0, nil
		}
		return 0, fmt.Errorf("absent lookup: %v", err)
	}
	coldNat := func(int) error { caches = NewNativeCaches(); return nil }
	openCounted := func(f func(i int) (int64, error)) func(i int) (int64, error) {
		return func(i int) (int64, error) {
			var err error
			if l, err = w.P.Dataset.OpenNative(ctx, w.Sim, caches, len(w.P.Dataset.Native)); err != nil {
				return 0, err
			}
			return f(i)
		}
	}
	nat("cold", "present", coldNat, openCounted(nget))
	nat("cold", "absent", coldNat, openCounted(nabs))
	caches = NewNativeCaches()
	w.Sim.Probe.Off(true)
	var err error
	if l, err = w.P.Dataset.OpenNative(ctx, w.Sim, caches, len(w.P.Dataset.Native)); err != nil {
		return err
	}
	for i := range 64 {
		_, _ = nget(n + i)
	}
	w.Sim.Probe.Off(false)
	nat("steady", "present", nil, nget)
	nat("steady", "absent", nil, nabs)
	nat("warm", "present", func(i int) error { _, err := nget(i); return err }, nget)
	return nil
}

func dirBytes(l npack.Layers) int {
	n := 0
	for _, p := range l {
		n += p.DirectoryBytes() + p.FilterBytes()
	}
	return n
}

type Options struct {
	N         int
	ColdN     int
	WalkSizes []int
	WalkReps  int
	Seed      uint64
	Skip      string
	Maintain  bool
}

type Result struct {
	Seed        uint64  `json:"seed"`
	Model       Model   `json:"model"`
	Cells       []Cell  `json:"cells"`
	Storage     Storage `json:"storage"`
	Generations string  `json:"generations"`
	Graph       string  `json:"graph"`
}

func Measure(t *testing.T, name, repo, out string, layers int, o Options, bubble func(*testing.T, func(*testing.T))) error {
	tag := fmt.Sprintf("%s-l%d", name, layers)
	if o.Maintain {
		tag += "-m"
	}
	dir := filepath.Join(out, tag)
	p, err := Prepare(context.Background(), name, repo, dir, layers, o.Maintain)
	if err != nil {
		return err
	}
	res := Result{Seed: o.Seed, Model: BucketModel}
	res.Model.Seed = o.Seed
	if res.Storage, err = tally(context.Background(), p, repo); err != nil {
		return err
	}
	var truth map[gitpack.SHA][]gitpack.SHA
	if !strings.Contains(o.Skip, "gen") {
		if truth, err = truthParents(repo); err != nil {
			return err
		}
	}
	var runErr error
	bubble(t, func(t *testing.T) {
		w, err := Enter(t.Context(), p, res.Model)
		if err != nil {
			runErr = err
			return
		}
		defer w.Close()
		ctx := t.Context()
		steps := []struct {
			name string
			f    func() error
		}{
			{"lookup", func() error { return w.Lookups(ctx, o.N, min(o.N, o.ColdN)) }},
			{"list", func() error { return w.Listings(ctx, min(o.N, o.ColdN)) }},
			{"walk", func() error { return w.Walks(ctx, o.WalkSizes, o.WalkReps) }},
			{"graph", func() error {
				var err error
				res.Graph, err = w.GraphCost(ctx, slices.Max(append([]int{10000}, o.WalkSizes...)))
				return err
			}},
			{"gen", func() error {
				var err error
				res.Generations, err = w.Generations(ctx, truth)
				return err
			}},
		}
		for _, s := range steps {
			if strings.Contains(o.Skip, s.name) {
				continue
			}
			if runErr = s.f(); runErr != nil {
				runErr = fmt.Errorf("%s: %w", s.name, runErr)
				return
			}
		}
		res.Cells = w.Cells
	})
	if runErr != nil {
		return runErr
	}
	printCells(os.Stdout, res.Cells)
	fmt.Printf("storage: %+v\ngenerations: %s\ngraph: %s\n", res.Storage, res.Generations, res.Graph)
	fmt.Printf("current layers: %d, native layers: %d\n", p.Dataset.Current, len(p.Dataset.Native))
	f, err := os.Create(filepath.Join(out, fmt.Sprintf("%s-s%d.json", tag, o.Seed)))
	if err != nil {
		return err
	}
	defer f.Close()
	return writeJSON(f, res)
}
