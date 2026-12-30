package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"math"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/bucket"
	bfs "go.majorcontext.com/motte/internal/bucket/fs"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerpack"
	"go.majorcontext.com/motte/internal/server"
	mstore "go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/workers"
	"go.majorcontext.com/motte/meta/sqlite"
	"go.majorcontext.com/motte/signing"
)

// burstEvent is one line that a node process prints: a call to the service, a try of a mount, or the end of a fill.
type burstEvent struct {
	Kind   string  `json:"kind"`
	Name   string  `json:"name,omitempty"`
	Ms     float64 `json:"ms"`
	HeadMs float64 `json:"head_ms,omitempty"`
	Failed bool    `json:"failed,omitempty"`
	Try    int     `json:"try,omitempty"`
	Text   string  `json:"text,omitempty"`
}

// burstNode is what a node process gets on its standard input.
type burstNode struct {
	URL    string
	Repo   string
	Key    string
	Dir    string
	Base   string
	Layers []string
	// Chunks says that the node knows the keys of its layers, so that it reads their chunks.
	Chunks bool
	Limit  time.Duration
	Files  []string
	// Work holds, by the key of a layer, its files that every workspace reads first, as one command that opens many files does.
	Work   map[string][]string
	Mounts []burstMount
}

type burstMount struct {
	At time.Duration
	WS string
}

// farBucket waits before each call as a bucket across a network does: a log-normal time with the given median and 95th
// percentile, at most 2.5 s.
type farBucket struct {
	bucket.Store
	on        *atomic.Bool
	mid, wide float64
	seen      *rangeLog
}

const rangeBlock = 64 << 10

type rangeName struct {
	key    string
	off, n int64
}

// rangeLog counts how often the service reads the same range, and the same block, of the bucket again. A range that
// requests share, or that the cache of the service holds, is one read.
type rangeLog struct {
	mu           sync.Mutex
	reads, bytes int64
	ranges       map[rangeName]int
	blocks       map[rangeName]int
}

func newRangeLog() *rangeLog {
	return &rangeLog{ranges: map[rangeName]int{}, blocks: map[rangeName]int{}}
}

func (l *rangeLog) add(key string, off, n int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reads++
	l.bytes += n
	l.ranges[rangeName{key, off, n}]++
	for b := off / rangeBlock; b*rangeBlock < off+n; b++ {
		l.blocks[rangeName{key: key, off: b}]++
	}
}

type rangeStats struct {
	Reads          int64   `json:"reads"`
	MiB            int64   `json:"mib"`
	Ranges         int     `json:"different_ranges"`
	ReadsPerRange  float64 `json:"reads_per_range"`
	Blocks         int     `json:"different_blocks_64k"`
	ReadsPerBlock  float64 `json:"reads_per_block"`
	MostOfOneRange int     `json:"most_reads_of_a_range"`
}

func (l *rangeLog) stats() rangeStats {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := rangeStats{Reads: l.reads, MiB: l.bytes >> 20, Ranges: len(l.ranges), Blocks: len(l.blocks)}
	touches := 0
	for _, n := range l.blocks {
		touches += n
	}
	for _, n := range l.ranges {
		st.MostOfOneRange = max(st.MostOfOneRange, n)
	}
	st.ReadsPerRange = math.Round(100*float64(l.reads)/float64(max(1, st.Ranges))) / 100
	st.ReadsPerBlock = math.Round(100*float64(touches)/float64(max(1, st.Blocks))) / 100
	return st
}

func (b farBucket) Unwrap() bucket.Store { return b.Store }

func (b farBucket) wait(ctx context.Context) error {
	if !b.on.Load() {
		return nil
	}
	ms := min(b.mid*math.Exp(b.wide*rand.NormFloat64()), 2500)
	return slowBucket{d: time.Duration(ms * 1e6)}.wait(ctx)
}

func (b farBucket) read(ctx context.Context, key string, off int64, f func() ([]byte, error)) ([]byte, error) {
	if err := b.wait(ctx); err != nil {
		return nil, err
	}
	d, err := f()
	if b.on.Load() {
		b.seen.add(key, off, int64(len(d)))
	}
	return d, err
}

func (b farBucket) Get(ctx context.Context, key string) ([]byte, error) {
	return b.read(ctx, key, 0, func() ([]byte, error) { return b.Store.Get(ctx, key) })
}

func (b farBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	return b.read(ctx, key, off, func() ([]byte, error) { return b.Store.GetRange(ctx, key, off, n) })
}

func (b farBucket) Create(ctx context.Context, key string, data []byte) (bool, error) {
	if err := b.wait(ctx); err != nil {
		return false, err
	}
	return b.Store.Create(ctx, key, data)
}

func (b farBucket) CreateFrom(ctx context.Context, key string, r io.Reader) (bool, error) {
	if err := b.wait(ctx); err != nil {
		return false, err
	}
	return b.Store.CreateFrom(ctx, key, r)
}

// waitLog collects how long the requests of each route waited for their memory, from the call of begin.
type waitLog struct {
	spanLog
	from time.Time
	by   map[string][]float64
}

func (l *waitLog) begin() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.from = time.Now()
}

func (l *waitLog) OnEnd(sp sdktrace.ReadOnlySpan) {
	l.mu.Lock()
	early := l.from.IsZero() || sp.StartTime().Before(l.from)
	l.mu.Unlock()
	if early {
		return
	}
	for _, a := range sp.Attributes() {
		if a.Key == "slot_wait_ms" {
			l.mu.Lock()
			l.by[sp.Name()] = append(l.by[sp.Name()], a.Value.AsFloat64())
			l.mu.Unlock()
		}
	}
}

type burstStats struct {
	N      int     `json:"n"`
	P50    float64 `json:"p50_ms"`
	P95    float64 `json:"p95_ms"`
	Max    float64 `json:"max_ms"`
	Failed int     `json:"failed,omitempty"`
}

func burstStat(ms []float64, failed int) burstStats {
	if len(ms) == 0 {
		return burstStats{Failed: failed}
	}
	slices.Sort(ms)
	at := func(p float64) float64 { return math.Round(ms[int(p*float64(len(ms)-1))]) }
	return burstStats{N: len(ms), P50: at(.5), P95: at(.95), Max: at(1), Failed: failed}
}

// burstTree makes a tree of files in directories of 100. It returns the objects in runs of near files, because a pack that
// maintenance wrote holds near files in one place and a push of single files does not.
func burstTree(seed uint64, files, run int) (objs []gitpack.Object, root gitpack.SHA, names []string) {
	r := rand.New(rand.NewPCG(seed, 2))
	var top []byte
	var trees []gitpack.Object
	for d := range files / 100 {
		var dir []byte
		for f := range 100 {
			data := make([]byte, 200+int(r.ExpFloat64()*2700))
			for i := range data {
				data[i] = "0123456789abcdef"[r.IntN(16)]
			}
			sha := gitpack.Hash(gitpack.Blob, data)
			objs = append(objs, gitpack.Object{Type: gitpack.Blob, Data: data})
			dir = append(append(dir, fmt.Sprintf("100644 f%03d\x00", f)...), sha[:]...)
			names = append(names, fmt.Sprintf("d%04d/f%03d", d, f))
		}
		sha := gitpack.Hash(gitpack.Tree, dir)
		trees = append(trees, gitpack.Object{Type: gitpack.Tree, Data: dir})
		top = append(append(top, fmt.Sprintf("40000 d%04d\x00", d)...), sha[:]...)
	}
	runs := slices.Collect(slices.Chunk(objs, run))
	r.Shuffle(len(runs), func(i, j int) { runs[i], runs[j] = runs[j], runs[i] })
	objs = append(slices.Concat(runs...), trees...)
	return append(objs, gitpack.Object{Type: gitpack.Tree, Data: top}), gitpack.Hash(gitpack.Tree, top), names
}

// firstFiles returns at most n regular files below dir, in the order of a walk.
func firstFiles(fsys fs.FS, dir string, n int) ([]string, error) {
	var names []string
	err := fs.WalkDir(fsys, dir, func(name string, d fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		case len(names) >= n:
			return fs.SkipAll
		case d.Type().IsRegular():
			names = append(names, name)
		}
		return nil
	})
	return names, err
}

func buildChunks(ctx context.Context, st store.Store, dir, tree, key string) (store.ChunkBuild, error) {
	root, err := gitpack.ParseSHA(tree)
	if err != nil {
		return store.ChunkBuild{}, err
	}
	c := store.NewCache(st, dir)
	if err := c.UseSegments(); err != nil {
		return store.ChunkBuild{}, err
	}
	defer c.Close()
	if _, err := c.PrefetchTrees(ctx, root, store.DefaultPrefetchTreeEntries); err != nil {
		return store.ChunkBuild{}, err
	}
	return c.BuildChunks(ctx, root, key, store.DefaultPrefetchTreeEntries)
}

func runBurst(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("burst", flag.ContinueOnError)
	nodes := f.Int("nodes", 20, "node processes, each with an empty cache")
	mounts := f.Int("mounts", 50, "workspaces that start, spread over the nodes")
	window := f.Duration("window", 2*time.Minute, "time over which they start")
	layers := f.Int("layers", 2, "workspace layers of each workspace")
	files := f.Int("files", 15000, "files of one layer, a multiple of 100")
	layerDir := f.String("layer", "", "directory whose node_modules is one more layer")
	chunks := f.Bool("chunks", false, "build the chunks of the layers before the start, and let the nodes read them")
	baseFiles := f.Int("base-files", 20000, "files of the base commit, a multiple of 100")
	run := f.Int("run", 4, "files that lie together in a pack")
	mid := f.Float64("p50", 87, "median wait of a bucket call in ms")
	high := f.Float64("p95", 300, "95th percentile of the wait of a bucket call in ms")
	limit := f.Duration("mount-limit", 2*time.Minute, "time limit of one try of a mount")
	most := f.Duration("d", 15*time.Minute, "time limit of the run")
	small := f.Int("small", 8, "clients that read, and clients that write, one small object at a time")
	work := f.Int("work", 400, "files of each layer that a workspace reads first, 8 at a time")
	rangeCache := f.Int64("range-cache", mstore.DefaultRangeCacheBytes>>20, "MiB of the range cache of the service")
	nodeBinary := f.String("node-binary", "", "load tool that runs as the nodes, to pair another release of the plugin with this service (default: this one)")
	dir := f.String("dir", "", "working directory (default: a new temporary directory)")
	if err := f.Parse(args); err != nil {
		return err
	}
	for _, n := range []int{*files, *baseFiles} {
		if n < 100 || n%100 != 0 {
			return fmt.Errorf("%d files: want a multiple of 100, because a directory has 100 files", n)
		}
	}
	if *dir == "" {
		d, err := os.MkdirTemp("", "burst")
		if err != nil {
			return err
		}
		defer os.RemoveAll(d)
		*dir = d
	}
	db, err := sqlite.Open(ctx, filepath.Join(*dir, "meta.db"))
	if err != nil {
		return err
	}
	defer db.Close()
	root, err := bfs.New(filepath.Join(*dir, "objects"))
	if err != nil {
		return err
	}
	var far atomic.Bool
	seen := newRangeLog()
	b := farBucket{root.Bucket("motte"), &far, *mid, math.Log(*high / *mid) / 1.645, seen}
	key, err := signing.Generate()
	if err != nil {
		return err
	}
	signer := grant.Signer{Kid: "bench", Key: key}
	waits := &waitLog{by: map[string][]float64{}}
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(waits)))
	srv := server.New(server.Config{Meta: db, Bucket: b, Warm: true, RangeCacheBytes: *rangeCache << 20,
		Verifier: grant.NewVerifier(grant.Key{Kid: "bench", Public: key.Public(), Scopes: []grant.Scope{grant.ScopeNode, grant.ScopeOperator}})})
	group := workers.New(ctx)
	if err := srv.Start(group, true); err != nil {
		return err
	}
	defer func() {
		_ = group.Drain(context.WithoutCancel(ctx))
		srv.Close()
	}()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	hs := &http.Server{Handler: srv.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = hs.Serve(ln) }()
	defer hs.Close()
	url := "http://" + ln.Addr().String()
	op := client.New(url, func(context.Context) (string, error) {
		return signer.Mint(grant.Claims{Scope: grant.ScopeOperator, Exp: time.Now().Add(grant.MaxLife(grant.ScopeOperator)).Unix()})
	}, client.WithBudget(0))
	path, err := op.CreateRepo(ctx, "burst", "bench")
	if err != nil {
		return err
	}
	repo := "native:" + path
	// A grant of a node lives for less than a slow run, so each request mints its own.
	mint := func(ws string) client.GrantFunc {
		return func(context.Context) (string, error) {
			return signer.Mint(grant.Claims{Scope: grant.ScopeNode, WS: ws, Epoch: 1, Repo: repo, Exp: time.Now().Add(grant.NodeLife).Unix()})
		}
	}
	claim := func(ws string) (client.GrantFunc, error) {
		_, err := op.Claim(ctx, ws, api.ClaimRequest{Epoch: 1, Owner: "bench", Repo: repo})
		return mint(ws), err
	}
	g, err := claim("ws-fill")
	if err != nil {
		return err
	}
	wc := client.New(url, g, client.WithBudget(0))
	put := func(objs []gitpack.Object) error {
		for part := range slices.Chunk(objs, 5000) {
			out := make([]client.Object, len(part))
			for i, o := range part {
				out[i] = client.Object{Type: o.Type.String(), Data: o.Data}
			}
			if _, err := wc.PutObjects(ctx, out); err != nil {
				return err
			}
		}
		return nil
	}
	objs, tree, names := burstTree(1, *baseFiles, *run)
	who := "bench <bench@example.invalid> 1700000000 +0000"
	commit := gitpack.Object{Type: gitpack.Commit, Data: []byte("tree " + tree.String() + "\nauthor " + who + "\ncommitter " + who + "\n\nbase\n")}
	if err := put(append(objs, commit)); err != nil {
		return fmt.Errorf("fill the base: %w", err)
	}
	var blobs []string
	for _, o := range objs[:*baseFiles] {
		blobs = append(blobs, gitpack.Hash(gitpack.Blob, o.Data).String())
	}
	var keys []string
	first := map[string][]string{}
	st := &store.HTTPStore{BaseURL: url, Grant: g}
	built := func(tree string) error {
		if !*chunks {
			return nil
		}
		out, err := buildChunks(ctx, st, filepath.Join(*dir, "fill"), tree, keys[len(keys)-1])
		fmt.Fprintf(os.Stderr, "motte-loadtest: built %d chunks of %d bytes\n", out.Built, out.Stored)
		return err
	}
	for i := range *layers {
		objs, tree, names := burstTree(uint64(100+i), *files, *run)
		if err := put(objs); err != nil {
			return fmt.Errorf("fill a layer: %w", err)
		}
		sum := sha256.Sum256([]byte(tree.String()))
		keys = append(keys, hex.EncodeToString(sum[:]))
		first[keys[i]] = names[:min(*work, len(names))]
		var n int64
		for _, o := range objs {
			n += int64(len(o.Data))
		}
		if _, err := wc.PutLayer(ctx, keys[i], tree.String(), int64(*files), n); err != nil {
			return fmt.Errorf("put a layer: %w", err)
		}
		if err := built(tree.String()); err != nil {
			return fmt.Errorf("build the chunks of a layer: %w", err)
		}
	}
	if *layerDir != "" {
		from, err := os.OpenRoot(*layerDir)
		if err != nil {
			return err
		}
		defer from.Close()
		res, err := layerpack.Pack(ctx, layerpack.Files(from), st, layerpack.Options{Mount: "/work", Roots: []string{"node_modules"}, Limits: layerpack.Limits{Files: 1 << 20, Bytes: 8 << 30}})
		if err != nil {
			return fmt.Errorf("pack %s: %w", *layerDir, err)
		}
		sum := sha256.Sum256([]byte(res.Tree.String()))
		keys = append(keys, hex.EncodeToString(sum[:]))
		if first[keys[len(keys)-1]], err = firstFiles(from.FS(), "node_modules", *work); err != nil {
			return err
		}
		if _, err := wc.PutLayer(ctx, keys[len(keys)-1], res.Tree.String(), res.Files, res.Bytes); err != nil {
			return fmt.Errorf("put a layer: %w", err)
		}
		if err := built(res.Tree.String()); err != nil {
			return fmt.Errorf("build the chunks of a layer: %w", err)
		}
	}
	plan := make([]burstNode, *nodes)
	seed, err := key.PEM()
	if err != nil {
		return err
	}
	for i := range plan {
		plan[i] = burstNode{URL: url, Repo: repo, Key: string(seed), Dir: filepath.Join(*dir, fmt.Sprintf("node%d", i)), Base: gitpack.Hash(gitpack.Commit, commit.Data).String(),
			Layers: keys, Chunks: *chunks, Limit: *limit, Files: names, Work: first}
	}
	for i := range *mounts {
		ws := fmt.Sprintf("ws-%d", i)
		if _, err := claim(ws); err != nil {
			return err
		}
		n := &plan[i%*nodes]
		n.Mounts = append(n.Mounts, burstMount{At: time.Duration(i) * *window / time.Duration(*mounts), WS: ws})
	}
	fmt.Fprintln(os.Stderr, "motte-loadtest: filled; the burst starts")
	far.Store(true)
	waits.begin()
	ctx, cancel := context.WithTimeout(ctx, *most)
	defer cancel()
	return burstReport(ctx, burstRun{node: *nodeBinary, plan: plan, url: url, small: *small, blobs: blobs, grant: g, waits: waits, seen: seen})
}
