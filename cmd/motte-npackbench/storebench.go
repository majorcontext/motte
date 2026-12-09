package main

import (
	"bytes"
	"compress/zlib"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/storage"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/bucket/fs"
	"go.majorcontext.com/motte/internal/bucket/gcs"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta/sqlite"
)

var ()

type StoreReport struct {
	Dataset string           `json:"dataset"`
	Model   Model            `json:"bucket_model"`
	Cells   []Cell           `json:"cells"`
	Storage []StoreStorage   `json:"storage"`
	Writes  []WriteCell      `json:"writes,omitempty"`
	Trees   map[string][]int `json:"list_tree_entries"`
}

type StoreStorage struct {
	Layers    int   `json:"layers"`
	Git       int64 `json:"git_layers_bytes"`
	Native    int64 `json:"native_layers_bytes"`
	Fetched   int64 `json:"git_clone_pack_bytes"`
	GitLayers int   `json:"git_layers"`
	GitGraphs int   `json:"git_layers_with_graph"`
}

type storeWorld struct {
	git, native store.Repo
	name        string
	layers      int
	sim         *SimBucket
	meta        *sqlite.Store
	d           *Dataset
	r           *rand.Rand
	seed        uint64
	n           int
	big         [][]Ref
	starts      []gitpack.SHA
	sides       []gitpack.SHA
	only        map[string]bool
	trace       bool
	trees1k     []gitpack.SHA
	root        gitpack.SHA
}

func storeBench(args []string) error {
	fl := flag.NewFlagSet("store", flag.ContinueOnError)
	repo := fl.String("repo", "", "bare repository")
	name := fl.String("name", "", "dataset name")
	out := fl.String("out", "", "work directory")
	layerList := fl.String("layers", "1,8,32", "layer counts")
	n := fl.Int("n", 200, "samples of each cell")
	walks := fl.Int("walks", 20, "samples of each walk and list cell")
	seed := fl.Uint64("seed", 1, "seed")
	lands := fl.Int("lands", 200, "lands of the write row, 0 for none")
	push := fl.Int("push", 20, "lands in one push of the write row")
	skip := fl.String("skip", "", "comma-separated ops to skip")
	only := fl.String("only", "", "comma-separated ops to run, all when empty")
	trace := fl.Bool("trace", false, "print the bucket reads of the first sample of each cell")
	gcsName := fl.String("gcs", "", "a GCS bucket in place of the local file system, with no latency model")
	dump := fl.String("history-dump", "", "write the history pack of the tip, with -history-n commits, to this file, in the wire framing of the route")
	dumpN := fl.Int("history-n", 8, "commits of the -history-dump window")
	keep := fl.Bool("keep", false, "keep the bucket, the meta store and the git packs of each layer count")
	if err := fl.Parse(args); err != nil {
		return err
	}
	if *repo == "" || *out == "" || *name == "" {
		return errors.New("store: -repo, -name and -out are required")
	}
	ctx := context.Background()
	rep := StoreReport{Dataset: *name, Model: BucketModel, Trees: map[string][]int{}}
	skips := map[string]bool{}
	for _, s := range strings.Split(*skip, ",") {
		skips[s] = s != ""
	}
	if *push <= 0 || *lands < 0 || *n <= 0 || *walks <= 0 {
		return errors.New("store: -push, -n and -walks must be positive and -lands not negative")
	}
	buckets := benchBuckets{gcs: *gcsName, run: fmt.Sprintf("%s_%d", *name, time.Now().UnixNano())}
	onlys := map[string]bool{}
	for _, s := range strings.Split(*only, ",") {
		if s != "" {
			onlys[s] = true
		}
	}
	for _, f := range strings.Split(*layerList, ",") {
		layers, err := strconv.Atoi(f)
		if err != nil {
			return err
		}
		if layers <= 0 {
			return fmt.Errorf("store: layer count %d is not positive", layers)
		}
		dir := filepath.Join(*out, fmt.Sprintf("%s-%d", *name, layers))
		w, err := newStoreWorld(ctx, buckets, *name, *repo, dir, layers, *seed)
		if err != nil {
			return err
		}
		w.n, w.only, w.trace = *n, onlys, *trace
		if *dump != "" {
			if err := w.dumpHistory(ctx, *dump, *dumpN); err != nil {
				return err
			}
		}
		st, err := w.storage(ctx, *repo)
		if err != nil {
			return err
		}
		rep.Storage = append(rep.Storage, st)
		cells, sizes, err := w.run(ctx, *walks, skips)
		rep.Cells = append(rep.Cells, cells...)
		rep.Trees[strconv.Itoa(layers)] = sizes
		w.meta.Close()
		if err != nil {
			return err
		}
		printCells(os.Stdout, cells)
		if err := save(*out, *name, rep, dir, *keep); err != nil {
			return err
		}
	}
	if *lands > 0 {
		dir := filepath.Join(*out, *name+"-writes")
		ws, err := writeRow(ctx, buckets, *repo, dir, *lands, *push, *seed)
		if err != nil {
			return err
		}
		rep.Writes = ws
		return save(*out, *name, rep, dir, *keep)
	}
	return save(*out, *name, rep, "", true)
}

// save writes the report after each layer count, so a run that fails later keeps what it measured, and drops the
// work directory of that count, which holds a whole copy of the repository in each form.
func save(out, name string, rep StoreReport, dir string, keep bool) error {
	f, err := os.Create(filepath.Join(out, name+"-store.json"))
	if err != nil {
		return err
	}
	if err := writeJSON(f, rep); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if keep {
		return nil
	}
	return os.RemoveAll(dir)
}

type benchBuckets struct {
	gcs, run string
}

func (b benchBuckets) open(ctx context.Context, dir, sub string) (bucket.Store, Model, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, Model{}, err
	}
	if b.gcs == "" {
		root, err := fs.New(filepath.Join(dir, "bucket"))
		if err != nil {
			return nil, Model{}, err
		}
		return root.Bucket(sub), BucketModel, nil
	}
	client, err := storage.NewClient(ctx)
	if err != nil {
		return nil, Model{}, err
	}
	return gcs.New(client, b.gcs), Model{InFlight: BucketModel.InFlight}, nil
}

func newStoreWorld(ctx context.Context, buckets benchBuckets, name, repo, dir string, layers int, seed uint64) (*storeWorld, error) {
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	inner, model, err := buckets.open(ctx, dir, "bench")
	if err != nil {
		return nil, err
	}
	sim := NewSimBucket(inner, model)
	sim.Probe.Off(true)
	m, err := sqlite.Open(ctx, filepath.Join(dir, "meta.db"))
	if err != nil {
		return nil, err
	}
	w := &storeWorld{git: store.Repo{Prefix: "native", Path: fmt.Sprintf("repo_git_%s_%d", buckets.run, layers)}, native: store.Repo{Prefix: "native", Path: fmt.Sprintf("repo_npack_%s_%d", buckets.run, layers)}, name: name, layers: layers, sim: sim, meta: m, r: rand.New(rand.NewPCG(seed, 7)), seed: seed}
	keys := make([]string, layers)
	rb, err := store.New(sim, m).RepoBucket(w.native)
	if err != nil {
		return nil, err
	}
	w.d, err = BuildDataset(ctx, name, repo, dir, layers, rb, func(i int) string {
		keys[i] = fmt.Sprintf("npack/l%03d.npack", i)
		return keys[i]
	})
	if err != nil {
		return nil, err
	}
	var man midx.Manifest
	for i, l := range w.d.Native {
		man.Layers = append(man.Layers, midx.Entry{Key: keys[i], Objects: l.Info.Objects, Bytes: l.Info.Length, Size: l.Info.Length,
			Class: midx.ClassNative, GraphSize: l.Info.GraphLen, FileSum: hex.EncodeToString(l.Info.SHA256[:]), TrailerSum: hex.EncodeToString(l.Info.TrailerSHA256[:])})
	}
	body, err := man.Encode()
	if err != nil {
		return nil, err
	}
	if _, err := m.SwapManifest(ctx, w.native.String(), 0, body); err != nil {
		return nil, err
	}
	svc := store.New(sim, m)
	if err := w.d.Import(ctx, svc, w.git); err != nil {
		return nil, err
	}
	svc.StopKept()
	if err := w.check(ctx); err != nil {
		return nil, err
	}
	w.big = w.largest(8)
	w.root, w.trees1k, err = listTrees(repo, w.d.Tip)
	if err != nil {
		return nil, err
	}
	out, err := gitOut(repo, "", "rev-list", "--first-parent", "-n", "4000", w.d.Tip.String())
	for _, f := range strings.Fields(out) {
		if s, err := gitpack.ParseSHA(f); err == nil {
			w.starts = append(w.starts, s)
		}
	}
	if err != nil {
		return nil, err
	}
	merges, err := gitOut(repo, "", "rev-list", "--first-parent", "--merges", "--parents", "-n", "4000", w.d.Tip.String())
	for line := range strings.SplitSeq(merges, "\n") {
		if f := strings.Fields(line); len(f) > 2 {
			if s, err := gitpack.ParseSHA(f[2]); err == nil {
				w.sides = append(w.sides, s)
			}
		}
	}
	sim.Probe.Off(false)
	return w, err
}

func (w *storeWorld) check(ctx context.Context) error {
	svc := store.New(w.sim, w.meta)
	defer svc.StopKept()
	for range 50 {
		o := w.d.Pick(w.r, 0)
		if o.Size > gitpack.MaxObjectBytes {
			continue
		}
		for _, side := range []store.Repo{w.git, w.native} {
			k, b, err := svc.Get(ctx, side, o.OID)
			if err != nil || k != o.Kind || gitpack.Hash(k, b) != o.OID {
				return fmt.Errorf("store: check of %s on %s: %v", o.OID, side, err)
			}
		}
	}
	if st := svc.NativeStats(); st.AheadReads+st.BodyReads == 0 {
		return errors.New("store: the native side read no native record")
	}
	return nil
}

func (w *storeWorld) largest(n int) [][]Ref {
	refs := slices.Clone(w.d.Objects)
	slices.SortFunc(refs, func(a, b Ref) int { return int(b.Size - a.Size) })
	var out [][]Ref
	for _, r := range refs {
		if len(out) == n {
			break
		}
		if r.Kind == gitpack.Blob && r.Size > 1<<20 && r.Size <= gitpack.MaxObjectBytes {
			out = append(out, []Ref{r})
		}
	}
	return out
}

func listTrees(repo string, tip gitpack.SHA) (gitpack.SHA, []gitpack.SHA, error) {
	out, err := gitOut(repo, "", "ls-tree", "-r", "-t", "--format=%(objecttype) %(objectname) %(path)", tip.String())
	if err != nil {
		return gitpack.SHA{}, nil, err
	}
	rootOut, err := gitOut(repo, "", "rev-parse", tip.String()+"^{tree}")
	if err != nil {
		return gitpack.SHA{}, nil, err
	}
	root, err := gitpack.ParseSHA(strings.TrimSpace(rootOut))
	if err != nil {
		return root, nil, err
	}
	dirs := map[string]gitpack.SHA{"": root}
	count := map[string]int{}
	for line := range strings.SplitSeq(out, "\n") {
		f := strings.SplitN(line, " ", 3)
		if len(f) < 3 {
			continue
		}
		count[filepath.Dir("/" + f[2])[1:]]++
		if f[0] == "tree" {
			if s, err := gitpack.ParseSHA(f[1]); err == nil {
				dirs[f[2]] = s
			}
		}
	}
	type dir struct {
		sha gitpack.SHA
		n   int
	}
	var all []dir
	for p, s := range dirs {
		all = append(all, dir{s, count[p]})
	}
	slices.SortFunc(all, func(a, b dir) int { return b.n - a.n })
	var picked []gitpack.SHA
	for _, d := range all {
		if d.n >= 500 && d.n <= 2000 {
			picked = append(picked, d.sha)
		}
	}
	if len(picked) == 0 {
		for _, d := range all[:min(4, len(all))] {
			picked = append(picked, d.sha)
		}
	}
	return root, picked, nil
}

func (w *storeWorld) storage(ctx context.Context, repo string) (StoreStorage, error) {
	st := StoreStorage{Layers: w.layers, Fetched: gitPackBytes(repo)}
	man, err := w.meta.Manifest(ctx, w.git.String())
	if err != nil {
		return st, err
	}
	mf, err := midx.DecodeManifest(man.Body)
	if err != nil {
		return st, err
	}
	for _, l := range mf.Layers {
		st.GitLayers++
		if l.Graph != "" {
			st.GitGraphs++
		}
	}
	for _, side := range []struct {
		r   store.Repo
		dst *int64
	}{{w.git, &st.Git}, {w.native, &st.Native}} {
		rb, err := store.New(w.sim.Store, w.meta).RepoBucket(side.r)
		if err != nil {
			return st, err
		}
		after := ""
		for {
			keys, err := rb.List(ctx, "", after, 1000)
			if err != nil {
				return st, err
			}
			if len(keys) == 0 {
				break
			}
			for _, k := range keys {
				b, err := rb.Get(ctx, k)
				if err != nil {
					return st, err
				}
				*side.dst += int64(len(b))
			}
			after = keys[len(keys)-1]
		}
	}
	return st, nil
}

type storeOp struct {
	name  string
	state string
	n     int
	do    func(ctx context.Context, svc *store.Service, side store.Repo, i int) (int64, error)
}

func (w *storeWorld) run(ctx context.Context, walks int, skip map[string]bool) ([]Cell, []int, error) {
	var sizes []int
	var cells []Cell
	absent := func(i int) gitpack.SHA {
		var s gitpack.SHA
		r := rand.New(rand.NewPCG(w.seed, uint64(i)))
		for j := range s {
			s[j] = byte(r.Uint32())
		}
		return s
	}
	present := func(i int) Ref {
		r := rand.New(rand.NewPCG(w.seed, uint64(i)+1<<32))
		for {
			o := w.d.Objects[r.IntN(len(w.d.Objects))]
			if o.Size <= gitpack.MaxObjectBytes {
				return o
			}
		}
	}
	get := func(ctx context.Context, svc *store.Service, side store.Repo, i int) (int64, error) {
		o := present(i)
		_, b, err := svc.Get(ctx, side, o.OID)
		return int64(len(b)), err
	}
	miss := func(ctx context.Context, svc *store.Service, side store.Repo, i int) (int64, error) {
		_, _, err := svc.Get(ctx, side, absent(i))
		if errors.Is(err, store.ErrNotFound) {
			err = nil
		}
		return 0, err
	}
	list := func(ctx context.Context, svc *store.Service, side store.Repo, i int) (int64, error) {
		ts, err := svc.TreeBulk(ctx, side, w.trees1k[(i%len(w.trees1k)+len(w.trees1k))%len(w.trees1k)], 1, func(int64) error { return nil })
		if err == nil && len(ts) > 0 && i >= 0 && i < len(w.trees1k) && len(sizes) < len(w.trees1k) && side == w.git {
			sizes = append(sizes, len(ts[0].Entries))
		}
		return 0, err
	}
	list100k := func(ctx context.Context, svc *store.Service, side store.Repo, i int) (int64, error) {
		ts, err := svc.TreeBulk(ctx, side, w.root, 100000, func(int64) error { return nil })
		n := 0
		for _, t := range ts {
			n += len(t.Entries)
		}
		return int64(n), err
	}
	start := func(i int) gitpack.SHA {
		r := rand.New(rand.NewPCG(w.seed, uint64(i)+2<<32))
		return w.starts[r.IntN(len(w.starts))]
	}
	walkFrom := func(starts []gitpack.SHA) func(context.Context, *store.Service, store.Repo, int) (int64, error) {
		return func(ctx context.Context, svc *store.Service, side store.Repo, i int) (int64, error) {
			r := rand.New(rand.NewPCG(w.seed, uint64(i)+2<<32))
			cs, err := svc.CommitWalk(ctx, side, starts[r.IntN(len(starts))], 10000, 1<<30, func(int64, int64) error { return nil })
			return int64(len(cs)), err
		}
	}
	walk := walkFrom(w.starts)
	graphWalk := func(ctx context.Context, svc *store.Service, side store.Repo, i int) (int64, error) {
		rd, err := svc.Reader(ctx, side)
		if err != nil {
			return 0, err
		}
		seen := map[gitpack.SHA]bool{}
		queue := []gitpack.SHA{start(i)}
		var misses int64
		for len(queue) > 0 && len(seen) < 10000 {
			id := queue[0]
			queue = queue[1:]
			if seen[id] {
				continue
			}
			seen[id] = true
			_, parents, _, ok, err := rd.GraphCommit(ctx, id)
			if err != nil {
				return misses, err
			}
			if !ok {
				misses++
				_, d, err := rd.Get(ctx, id)
				if errors.Is(err, store.ErrNotFound) {
					continue
				}
				if err != nil {
					return misses, err
				}
				parents, _ = store.CommitParents(d)
			}
			queue = append(queue, parents...)
		}
		return misses, nil
	}
	first := func(ctx context.Context, svc *store.Service, side store.Repo, i int) (int64, error) {
		rd, err := svc.Reader(ctx, side)
		if err != nil {
			return 0, err
		}
		_, rc, err := rd.OpenBlob(ctx, w.big[(i%len(w.big)+len(w.big))%len(w.big)][0].OID, func(int64) error { return nil })
		if err != nil {
			return 0, err
		}
		defer rc.Close()
		var b [1]byte
		_, err = io.ReadFull(rc, b[:])
		return 1, err
	}
	ops := []storeOp{
		{"get", "cold", w.n, get}, {"get", "steady", w.n, get},
		{"absent", "cold", w.n, miss}, {"absent", "steady", w.n, miss},
		{"list1k", "cold", walks, list}, {"list1k", "steady", walks, list},
		{"list100k", "cold", walks, list100k},
		{"walk10k", "cold", walks, walk},
		{"graphwalk10k", "cold", walks, graphWalk},
	}
	if len(w.sides) > 0 {
		ops = append(ops, storeOp{"sidewalk10k", "cold", walks, walkFrom(w.sides)})
	}
	if len(w.big) > 0 {
		ops = append(ops, storeOp{"firstbyte", "cold", min(walks, 4*len(w.big)), first})
	}
	for _, op := range ops {
		if skip[op.name] || len(w.only) > 0 && !w.only[op.name+"/"+op.state] && !w.only[op.name] {
			continue
		}
		for _, side := range []store.Repo{w.git, w.native} {
			c, err := w.cell(ctx, op, side)
			if err != nil {
				return cells, sizes, err
			}
			cells = append(cells, c)
		}
	}
	if !skip["history"] && (len(w.only) == 0 || w.only["history"]) {
		hc, err := w.historyCells(ctx, walks)
		cells = append(cells, hc...)
		if err != nil {
			return cells, sizes, err
		}
	}
	if !skip["fetch"] && (len(w.only) == 0 || w.only["fetch"]) {
		for _, side := range []store.Repo{w.git, w.native} {
			c, err := w.fetch(ctx, side)
			if err != nil {
				return cells, sizes, err
			}
			cells = append(cells, c)
		}
	}
	return cells, sizes, nil
}

func (w *storeWorld) impl(side store.Repo) string {
	if side == w.native {
		return "native"
	}
	return "git"
}

func (w *storeWorld) cell(ctx context.Context, op storeOp, side store.Repo) (Cell, error) {
	c := Cell{Dataset: w.name, Impl: w.impl(side), Op: op.name, Layers: w.layers, CurL: w.layers, State: op.state, Seed: w.seed}
	var ss []Sample
	errs := 0
	var shared *store.Service
	if op.state == "steady" {
		shared = store.New(w.sim, w.meta)
		defer shared.StopKept()
		w.sim.Probe.Off(true)
		for i := range 64 {
			if _, err := op.do(ctx, shared, side, -1-i); err != nil {
				errs++
			}
		}
		w.sim.Probe.Off(false)
	}
	var alloc, cpu, vals []float64
	for i := range op.n {
		svc := shared
		if svc == nil {
			svc = store.New(w.sim, w.meta)
		}
		w.sim.Probe.Reset(uint64(i))
		if w.trace && i == 0 {
			fmt.Printf("trace %s %s %s layers %d\n", c.Impl, c.Op, c.State, w.layers)
			w.sim.Probe.SetTrace(func(key string, off, n int64, depth int) {
				fmt.Printf("  depth %3d  %-40s off %10d len %8d\n", depth, traceKey(key), off, n)
			})
		}
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		a0, c0, t0 := ms.TotalAlloc, cpuNow(), time.Now()
		v, err := op.do(ctx, svc, side, i)
		lat := time.Since(t0)
		w.sim.Probe.Wait()
		w.sim.Probe.SetTrace(nil)
		vals = append(vals, float64(v))
		cpu = append(cpu, float64(cpuNow()-c0)/1e6)
		runtime.ReadMemStats(&ms)
		alloc = append(alloc, float64(ms.TotalAlloc-a0)/(1<<20))
		if shared == nil {
			svc.StopKept()
		}
		if err != nil {
			errs++
			if errs == 1 {
				c.Note = err.Error()
			}
			continue
		}
		gets, bytes, depth := w.sim.Probe.Counts()
		ss = append(ss, Sample{Lat: lat, GETs: gets, Bytes: bytes, Useful: bytes, Depth: depth})
	}
	c = summarize(c, ss, errs)
	c.CPUms, c.AllocMiB, c.Value = dist(cpu, w.seed), dist(alloc, w.seed), dist(vals, w.seed)
	return c, nil
}

func (w *storeWorld) fetch(ctx context.Context, side store.Repo) (Cell, error) {
	c := Cell{Dataset: w.name, Impl: w.impl(side), Op: "fetch", Layers: w.layers, CurL: w.layers, State: "cold", Seed: w.seed}
	last := w.d.Objects[w.d.First[len(w.d.First)-1]:]
	shas := make([]gitpack.SHA, 0, len(last))
	for _, o := range last {
		if o.Size <= gitpack.MaxObjectBytes {
			shas = append(shas, o.OID)
		}
	}
	svc := store.New(w.sim, w.meta)
	defer svc.StopKept()
	rd, err := svc.Reader(ctx, side)
	if err != nil {
		return c, err
	}
	w.sim.Probe.Reset(0)
	c0, t0 := cpuNow(), time.Now()
	var whole, stored, other int64
	h := sha1.New()
	zw, _ := zlib.NewWriterLevel(h, zlib.BestSpeed)
	deflate := func(b []byte) error {
		zw.Reset(h)
		if _, err := zw.Write(b); err != nil {
			return err
		}
		return zw.Close()
	}
	err = rd.Copy(ctx, shas, 4<<20, func(int64) error { return nil }, func(s gitpack.SHA, raw *gitpack.Raw) error {
		switch {
		case raw == nil:
			other++
			_, b, err := rd.Get(ctx, s)
			if err != nil {
				return err
			}
			return deflate(b)
		case raw.Whole != nil:
			whole++
			return deflate(raw.Whole)
		}
		stored++
		_, err := h.Write(raw.Zlib)
		return err
	})
	lat, cpu := time.Since(t0), cpuNow()-c0
	if err != nil {
		return c, err
	}
	gets, bytes, depth := w.sim.Probe.Counts()
	c = summarize(c, []Sample{{Lat: lat, GETs: gets, Bytes: bytes, Useful: bytes, Depth: depth}}, 0)
	c.CPUms = dist([]float64{float64(cpu) / 1e6}, w.seed)
	c.Note = fmt.Sprintf("%d objects: %d deflated whole, %d sent as stored, %d read by Get", len(shas), whole, stored, other)
	return c, nil
}

type WriteCell struct {
	Impl      string                                  `json:"impl"`
	Batch     string                                  `json:"batch"`
	N         int                                     `json:"n"`
	Objects   float64                                 `json:"objects_per_put"`
	LatMS     Dist                                    `json:"latency_ms"`
	CPUms     Dist                                    `json:"cpu_ms"`
	Uploads   float64                                 `json:"uploads_per_put"`
	Native    int64                                   `json:"native_writes"`
	Fallbacks [len(store.NativeFallbackReasons)]int64 `json:"native_fallbacks"`
}

func writeRow(ctx context.Context, buckets benchBuckets, repo, dir string, lands, push int, seed uint64) ([]WriteCell, error) {
	all, err := landObjects(repo, lands)
	if err != nil {
		return nil, err
	}
	var pushes [][]gitpack.Object
	for i := 0; i < len(all); i += push {
		var p []gitpack.Object
		for _, l := range all[i:min(i+push, len(all))] {
			p = append(p, l...)
		}
		pushes = append(pushes, p)
	}
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	inner, model, err := buckets.open(ctx, dir, "writes")
	if err != nil {
		return nil, err
	}
	m, err := sqlite.Open(ctx, filepath.Join(dir, "meta.db"))
	if err != nil {
		return nil, err
	}
	defer m.Close()
	var out []WriteCell
	for _, batch := range []struct {
		name string
		puts [][]gitpack.Object
	}{{"land", all}, {"push", pushes}} {
		for _, native := range []bool{false, true} {
			cb := &countingBucket{Store: NewSimBucket(inner, model)}
			var opts []store.Option
			if native {
				opts = append(opts, store.WithNativeWrites(func(store.Repo) bool { return true }))
			}
			svc := store.New(cb, m, opts...)
			r := store.Repo{Prefix: "native", Path: fmt.Sprintf("repo_w_%s_%s_%t", buckets.run, batch.name, native)}
			c := WriteCell{Impl: map[bool]string{false: "git", true: "native"}[native], Batch: batch.name}
			var lat, cpu []float64
			objs := 0
			for _, put := range batch.puts {
				c0, t0 := cpuNow(), time.Now()
				for _, part := range putParts(put) {
					if _, err := svc.PutObjects(ctx, r, part); err != nil {
						return out, err
					}
				}
				lat = append(lat, float64(time.Since(t0))/1e6)
				cpu = append(cpu, float64(cpuNow()-c0)/1e6)
				objs += len(put)
			}
			svc.StopKept()
			st := svc.NativeStats()
			c.N, c.Objects = len(batch.puts), float64(objs)/float64(len(batch.puts))
			c.LatMS, c.CPUms = dist(lat, seed), dist(cpu, seed)
			c.Uploads = float64(cb.creates.Load()) / float64(len(batch.puts))
			c.Native, c.Fallbacks = st.Writes, st.Fallbacks
			out = append(out, c)
		}
	}
	return out, nil
}

func traceKey(key string) string {
	parts := strings.Split(key, "/")
	if len(parts) > 3 {
		parts = parts[3:]
	}
	k := strings.Join(parts, "/")
	if len(k) > 40 {
		k = k[:18] + ".." + k[len(k)-20:]
	}
	return k
}

func (w *storeWorld) dumpHistory(ctx context.Context, path string, n int) error {
	svc := store.New(w.sim, w.meta)
	defer svc.StopKept()
	var out bytes.Buffer
	if _, err := writeHistoryAnswer(ctx, svc, w.git, w.d.Tip, n, &out); err != nil {
		return err
	}
	return os.WriteFile(path, out.Bytes(), 0o644)
}
