package main

import (
	"context"
	"crypto/sha1"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/bucket"
	bfs "github.com/majorcontext/motte/internal/bucket/fs"
	"github.com/majorcontext/motte/internal/midx"
	"github.com/majorcontext/motte/internal/server"
	"github.com/majorcontext/motte/internal/workers"
	"github.com/majorcontext/motte/meta/sqlite"
	"github.com/majorcontext/motte/signing"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

type callCounts struct{ get, getRange, version, create, del, list, other atomic.Int64 }

func (c *callCounts) total() int64 {
	return c.get.Load() + c.getRange.Load() + c.version.Load() + c.create.Load() + c.del.Load() + c.list.Load() + c.other.Load()
}

func (c *callCounts) reads() int64 { return c.get.Load() + c.getRange.Load() }

type latencyBucket struct {
	bucket.Store
	d      time.Duration
	counts *callCounts
}

func (b latencyBucket) Unwrap() bucket.Store { return b.Store }

func (b latencyBucket) wait(ctx context.Context, n *atomic.Int64) error {
	n.Add(1)
	if b.d <= 0 {
		return nil
	}
	t := time.NewTimer(b.d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b latencyBucket) Get(ctx context.Context, key string) ([]byte, error) {
	if err := b.wait(ctx, &b.counts.get); err != nil {
		return nil, err
	}
	return b.Store.Get(ctx, key)
}

func (b latencyBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if err := b.wait(ctx, &b.counts.getRange); err != nil {
		return nil, err
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func (b latencyBucket) Version(ctx context.Context, key string) (string, error) {
	if err := b.wait(ctx, &b.counts.version); err != nil {
		return "", err
	}
	return b.Store.Version(ctx, key)
}

func (b latencyBucket) Create(ctx context.Context, key string, data []byte) (bool, error) {
	if err := b.wait(ctx, &b.counts.create); err != nil {
		return false, err
	}
	return b.Store.Create(ctx, key, data)
}

func (b latencyBucket) CreateFrom(ctx context.Context, key string, r io.Reader) (bool, error) {
	if err := b.wait(ctx, &b.counts.create); err != nil {
		return false, err
	}
	return b.Store.CreateFrom(ctx, key, r)
}

func (b latencyBucket) Delete(ctx context.Context, key, version string) error {
	if err := b.wait(ctx, &b.counts.del); err != nil {
		return err
	}
	return b.Store.Delete(ctx, key, version)
}

func (b latencyBucket) List(ctx context.Context, prefix, after string, limit int) ([]string, error) {
	if err := b.wait(ctx, &b.counts.list); err != nil {
		return nil, err
	}
	return b.Store.List(ctx, prefix, after, limit)
}

type spanRec struct {
	Name   string  `json:"name"`
	StartS float64 `json:"start_s"`
	Ms     float64 `json:"ms"`
	Attr   string  `json:"attr,omitempty"`
	start  time.Time
	end    time.Time
}

type spanLog struct {
	mu    sync.Mutex
	spans []spanRec
}

func (l *spanLog) OnStart(context.Context, sdktrace.ReadWriteSpan) {}
func (l *spanLog) Shutdown(context.Context) error                  { return nil }
func (l *spanLog) ForceFlush(context.Context) error                { return nil }

func (l *spanLog) OnEnd(sp sdktrace.ReadOnlySpan) {
	name := sp.Name()
	if !strings.HasPrefix(name, "vcs.land.") && !strings.HasPrefix(name, "vcs.maintain.") && name != "vcs.tail_compact" {
		return
	}
	attr := ""
	for _, a := range sp.Attributes() {
		if a.Key == "lock_ms" || a.Key == "items" || a.Key == "small_packs" || a.Key == "compacted" || a.Key == "tail" || a.Key == "layers" {
			attr += fmt.Sprintf("%s=%v ", a.Key, a.Value.Emit())
		}
	}
	l.mu.Lock()
	l.spans = append(l.spans, spanRec{Name: name, Ms: float64(sp.EndTime().Sub(sp.StartTime())) / 1e6, Attr: strings.TrimSpace(attr), start: sp.StartTime(), end: sp.EndTime()})
	l.mu.Unlock()
}

type slowLand struct {
	AtS          float64   `json:"at_s"`
	Seconds      float64   `json:"seconds"`
	SwapConflict float64   `json:"manifest_swap_conflicts_during"`
	BucketCalls  int64     `json:"bucket_calls_during_all_requests"`
	Spans        []spanRec `json:"overlapping_spans"`
}

type benchSample struct {
	At         float64 `json:"at_s"`
	LayersMax  float64 `json:"layers_max"`
	LayersSum  float64 `json:"layers_sum"`
	Packs      int     `json:"packs_in_bucket"`
	Layers     int     `json:"layers"`
	SmallPacks int     `json:"small_packs"`
	Calls      int64   `json:"bucket_calls"`
	HeapMiB    float64 `json:"heap_inuse_mib"`
	SysMiB     float64 `json:"sys_mib"`
	LandsDone  int64   `json:"lands_done"`
	LandErrors int64   `json:"land_errors"`
}

type walkSample struct {
	At      float64 `json:"at_s"`
	Seconds float64 `json:"seconds"`
	Commits int     `json:"commits"`
	Reads   int64   `json:"bucket_reads_all_requests_during_the_walk"`
}

type quantiles struct {
	N     int     `json:"n"`
	P50s  float64 `json:"p50_s"`
	P95s  float64 `json:"p95_s"`
	P99s  float64 `json:"p99_s"`
	Maxs  float64 `json:"max_s"`
	Means float64 `json:"mean_s"`
}

func quant(d []time.Duration) quantiles {
	q := quantiles{N: len(d)}
	if len(d) == 0 {
		return q
	}
	s := slices.Clone(d)
	slices.Sort(s)
	at := func(p float64) float64 { return s[min(len(s)-1, int(p*float64(len(s))))].Seconds() }
	var sum time.Duration
	for _, x := range d {
		sum += x
	}
	q.P50s, q.P95s, q.P99s, q.Maxs, q.Means = at(.5), at(.95), at(.99), s[len(s)-1].Seconds(), (sum / time.Duration(len(d))).Seconds()
	return q
}

type benchReport struct {
	Params      map[string]any     `json:"params"`
	Land        quantiles          `json:"land_latency"`
	LandRPC     quantiles          `json:"land_rpc_latency"`
	FromArrival quantiles          `json:"land_latency_from_scheduled_arrival"`
	Offered     int64              `json:"lands_offered"`
	Canceled    int64              `json:"lands_in_flight_at_the_end"`
	Unstarted   int64              `json:"lands_scheduled_and_not_started"`
	LandErrors  int64              `json:"land_errors"`
	Samples     []benchSample      `json:"samples"`
	Walks       []walkSample       `json:"walks"`
	FinalWalks  []walkSample       `json:"final_walks"`
	DrainedWalk []walkSample       `json:"drained_walks"`
	SlowLands   []slowLand         `json:"slow_lands"`
	SlowCount   int                `json:"slow_lands_count"`
	TailJobs    []spanRec          `json:"tail_compaction_runs"`
	Calls       map[string]int64   `json:"bucket_calls_total"`
	Metrics     map[string]float64 `json:"metrics_final"`
	MaxLayers   float64            `json:"layers_max_over_run"`
	MaxLayersX  int                `json:"layers_exact_max_over_run"`
	MaxSmall    int                `json:"small_packs_max_over_run"`
	MaxPacks    int                `json:"packs_max_over_run"`
	MaxHeapMiB  float64            `json:"heap_inuse_mib_max"`
	LandsDone   int64              `json:"lands_done"`
}

func treeBytes(entries map[string][2]string) []byte {
	names := make([]string, 0, len(entries))
	for n := range entries {
		names = append(names, n)
	}
	slices.SortFunc(names, func(a, b string) int {
		ka, kb := a, b
		if entries[a][0] == "40000" {
			ka += "/"
		}
		if entries[b][0] == "40000" {
			kb += "/"
		}
		return strings.Compare(ka, kb)
	})
	var out []byte
	for _, n := range names {
		e := entries[n]
		out = append(out, e[0]+" "+n+"\x00"...)
		out = append(out, rawSHA(e[1])...)
	}
	return out
}

func rawSHA(hexs string) []byte {
	b := make([]byte, len(hexs)/2)
	for i := range b {
		fmt.Sscanf(hexs[2*i:2*i+2], "%02x", &b[i])
	}
	return b
}

func objectName(typ string, data []byte) string {
	h := sha1.New()
	fmt.Fprintf(h, "%s %d\x00", typ, len(data))
	h.Write(data)
	return fmt.Sprintf("%x", h.Sum(nil))
}

func unstartedAfter(next, deadline time.Time, interval time.Duration) int64 {
	if next.After(deadline) {
		return 0
	}
	return int64(deadline.Sub(next)/interval) + 1
}

func countPacks(ctx context.Context, st bucket.Store) int {
	n, after := 0, ""
	for {
		keys, err := st.List(ctx, "", after, 1000)
		if err != nil || len(keys) == 0 {
			return n
		}
		for _, k := range keys {
			if strings.HasSuffix(k, ".pack") {
				n++
			}
		}
		after = keys[len(keys)-1]
	}
}

func gatherMetrics(srv *server.Server) map[string]float64 {
	out := map[string]float64{}
	fams, err := srv.Registry().Gather()
	if err != nil {
		return out
	}
	for _, f := range fams {
		if !strings.HasPrefix(f.GetName(), "motte_maintenance") && !strings.HasPrefix(f.GetName(), "motte_manifest") && !strings.HasPrefix(f.GetName(), "motte_compaction") && !strings.HasPrefix(f.GetName(), "motte_layer") && !strings.HasPrefix(f.GetName(), "motte_retired") {
			continue
		}
		for _, m := range f.GetMetric() {
			name := f.GetName()
			for _, l := range m.GetLabel() {
				name += "{" + l.GetName() + "=" + l.GetValue() + "}"
			}
			switch {
			case m.GetCounter() != nil:
				out[name] = m.GetCounter().GetValue()
			case m.GetGauge() != nil:
				out[name] = m.GetGauge().GetValue()
			}
		}
	}
	return out
}

func runMaintBench(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("maintbench", flag.ContinueOnError)
	dur := f.Duration("d", 10*time.Minute, "run time of the lands")
	latency := f.Duration("latency", 20*time.Millisecond, "wait added to every bucket call")
	writers := f.Int("writers", 8, "workspaces that land")
	rate := f.Float64("rate", 4, "lands a second, over all writers")
	mode := f.String("maintenance", "on", "on or pause")
	walkEvery := f.Duration("walk-every", 30*time.Second, "time between two walks of 1000 commits")
	sample := f.Duration("sample", 5*time.Second, "time between two samples")
	drain := f.Duration("drain", 2*time.Minute, "time to wait for maintenance to drain after the lands stop")
	dir := f.String("dir", "", "working directory (default: a new temporary directory)")
	slow := f.Duration("slow", 600*time.Millisecond, "lands slower than this are listed with the spans that overlap them")
	out := f.String("out", "", "file of the JSON report (default: standard output)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if *mode != "on" && *mode != "pause" {
		return errors.New("-maintenance must be on or pause")
	}
	if *dir == "" {
		d, err := os.MkdirTemp("", "maintbench")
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
	raw := root.Bucket("motte")
	counts := &callCounts{}
	key, err := signing.Generate()
	if err != nil {
		return err
	}
	pub := key.Public()
	scopes := []grant.Scope{grant.ScopeNode, grant.ScopeRead, grant.ScopeWrite, grant.ScopeImport, grant.ScopeOperator, grant.ScopeMerge}
	spans := &spanLog{}
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	srv := server.New(server.Config{Meta: db, Bucket: latencyBucket{raw, *latency, counts}, Verifier: grant.NewVerifier(grant.Key{Kid: "bench", Public: pub, Scopes: scopes}), Warm: true})
	group := workers.New(ctx)
	if err := srv.Start(group, *mode == "on"); err != nil {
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
	signer := grant.Signer{Kid: "bench", Key: key}
	mint := func(scope grant.Scope, repo string) func(context.Context) (string, error) {
		return func(context.Context) (string, error) {
			c := grant.Claims{Scope: scope, Repo: repo, Exp: time.Now().Add(grant.MaxLife(scope)).Unix()}
			if scope == grant.ScopeMerge {
				c.Refs = []string{"*"}
			}
			return signer.Mint(c)
		}
	}
	op := client.New(url, mint(grant.ScopeOperator, ""))
	path, err := op.CreateRepo(ctx, "maintbench", "bench")
	if err != nil {
		return fmt.Errorf("create repo: %w", err)
	}
	text := "native:" + path
	nodeFor := func(ws string) *client.Client {
		return client.New(url, func(context.Context) (string, error) {
			return signer.Mint(grant.Claims{Scope: grant.ScopeNode, WS: ws, Epoch: 1, Repo: text, Exp: time.Now().Add(grant.NodeLife).Unix()})
		}, client.WithBudget(2*time.Minute))
	}
	claim := func(ws string) error {
		_, err := op.Claim(ctx, ws, api.ClaimRequest{Epoch: 1, Owner: "bench", Repo: text})
		return err
	}
	wc := nodeFor("ws-mb-root")
	if err := claim("ws-mb-root"); err != nil {
		return fmt.Errorf("claim: %w", err)
	}
	mc := client.New(url, mint(grant.ScopeMerge, text), client.WithBudget(2*time.Minute))
	rc := client.New(url, mint(grant.ScopeRead, text), client.WithBudget(2*time.Minute))
	emptyTree := objectName("tree", nil)
	who := "bench <bench@example.invalid> 1700000000 +0000"
	commitText := func(tree, parent, msg string) []byte {
		s := "tree " + tree + "\n"
		if parent != "" {
			s += "parent " + parent + "\n"
		}
		return []byte(s + "author " + who + "\ncommitter " + who + "\n\n" + msg + "\n")
	}
	rootSHA := ""
	if r, err := mc.Ref(ctx, "main"); err == nil {
		rootSHA = r.Commit
	} else {
		rootCommit := commitText(emptyTree, "", "root")
		rootSHA = objectName("commit", rootCommit)
		if _, err := wc.PutObjects(ctx, []client.Object{{Type: "tree", Data: nil}, {Type: "commit", Data: rootCommit}}); err != nil {
			return fmt.Errorf("put root: %w", err)
		}
		if _, err := mc.SwapRef(ctx, "main", 0, rootSHA); err != nil {
			return fmt.Errorf("swap main: %w", err)
		}
	}
	rep := &benchReport{Params: map[string]any{"duration": dur.String(), "latency": latency.String(), "writers": *writers, "rate": *rate, "maintenance": *mode, "walk_every": walkEvery.String()}}
	start := time.Now()
	var lat []time.Duration
	type landRec struct {
		start, end             time.Time
		conflicts0, conflicts1 float64
		calls0, calls1         int64
	}
	var recs []landRec
	conflicts := func() float64 {
		var n float64
		fams, err := srv.Registry().Gather()
		if err != nil {
			return 0
		}
		for _, f := range fams {
			if f.GetName() == "motte_manifest_swap_conflicts_total" {
				for _, m := range f.GetMetric() {
					n += m.GetCounter().GetValue()
				}
			}
		}
		return n
	}
	var latMu sync.Mutex
	var done, errs, offered, canceled, unstarted atomic.Int64
	deadline := time.Now().Add(*dur)
	var landRPC, fromArrival []time.Duration
	lctx, stopLands := context.WithTimeout(ctx, *dur)
	defer stopLands()
	var wg sync.WaitGroup
	interval := time.Duration(float64(time.Second) * float64(*writers) / *rate)
	for w := range *writers {
		ws := fmt.Sprintf("ws-mb-%d", w)
		if err := claim(ws); err != nil {
			return err
		}
		node := nodeFor(ws)
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(uint64(w), 7))
			prev, files := rootSHA, map[string][2]string{}
			next := start.Add(time.Duration(rng.Int64N(int64(interval))))
			for k := 0; ; k, next = k+1, next.Add(interval) {
				if wait := time.Until(next); wait > 0 {
					select {
					case <-time.After(wait):
					case <-lctx.Done():
						unstarted.Add(unstartedAfter(next, deadline, interval))
						return
					}
				}
				if lctx.Err() != nil {
					unstarted.Add(unstartedAfter(next, deadline, interval))
					return
				}
				offered.Add(1)
				blob := []byte(fmt.Sprintf("writer %d land %d\n%s\n", w, k, strings.Repeat("x", 300)))
				files[fmt.Sprintf("f%02d", k%50)] = [2]string{"100644", objectName("blob", blob)}
				sub := treeBytes(files)
				subSHA := objectName("tree", sub)
				rootTree := treeBytes(map[string][2]string{fmt.Sprintf("w%02d", w): {"40000", subSHA}})
				rootTreeSHA := objectName("tree", rootTree)
				commit := commitText(rootTreeSHA, prev, fmt.Sprintf("w%d k%d", w, k))
				head := objectName("commit", commit)
				objs := []client.Object{{Type: "blob", Data: blob}, {Type: "tree", Data: sub}, {Type: "tree", Data: rootTree}, {Type: "commit", Data: commit}}
				t0 := time.Now()
				c0, k0 := conflicts(), counts.total()
				_, err := node.PutObjects(lctx, objs)
				var rpc time.Time
				if err == nil {
					rpc = time.Now()
					_, err = mc.Land(lctx, text, api.LandRequest{ID: shortID(fmt.Sprintf("w%d-k%d", w, k)), Ref: "main", Base: prev, Head: head})
				}
				if lctx.Err() != nil {
					canceled.Add(1)
					unstarted.Add(unstartedAfter(next.Add(interval), deadline, interval))
					return
				}
				if err != nil {
					errs.Add(1)
					fmt.Fprintln(os.Stderr, "land:", err)
					continue
				}
				latMu.Lock()
				lat = append(lat, time.Since(t0))
				landRPC = append(landRPC, time.Since(rpc))
				fromArrival = append(fromArrival, time.Since(next))
				recs = append(recs, landRec{start: t0, end: time.Now(), conflicts0: c0, conflicts1: conflicts(), calls0: k0, calls1: counts.total()})
				latMu.Unlock()
				done.Add(1)
				prev = head
			}
		})
	}
	var walkN atomic.Int64
	walk := func() walkSample {
		r, err := rc.Ref(ctx, "main")
		if err != nil {
			return walkSample{}
		}
		limit := 999 - int(walkN.Add(1)%100)
		before := counts.reads()
		t0 := time.Now()
		commits, err := rc.CommitWalk(ctx, r.Commit, limit)
		if err != nil {
			return walkSample{}
		}
		return walkSample{At: time.Since(start).Seconds(), Seconds: time.Since(t0).Seconds(), Commits: len(commits), Reads: counts.reads() - before}
	}
	layers := func() (int, int) {
		row, err := db.Manifest(ctx, text)
		if err != nil {
			return 0, 0
		}
		m, err := midx.DecodeManifest(row.Body)
		if err != nil {
			return 0, 0
		}
		small := 0
		for _, e := range m.Layers {
			if e.NPacks > 0 && e.Bytes/int64(e.NPacks) < 1<<20 {
				small += e.NPacks
			}
		}
		return len(m.Layers), small
	}
	snap := func() benchSample {
		nl, small := layers()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		m := gatherMetrics(srv)
		return benchSample{At: time.Since(start).Seconds(), LayersMax: m["motte_manifest_layers_max"], LayersSum: m["motte_manifest_layers_sum"], Packs: countPacks(ctx, raw), Layers: nl, SmallPacks: small, Calls: counts.total(), HeapMiB: float64(ms.HeapInuse) / (1 << 20), SysMiB: float64(ms.Sys) / (1 << 20), LandsDone: done.Load(), LandErrors: errs.Load()}
	}
	record := func(s benchSample) {
		rep.Samples = append(rep.Samples, s)
		rep.MaxLayers = max(rep.MaxLayers, s.LayersMax)
		rep.MaxLayersX = max(rep.MaxLayersX, s.Layers)
		rep.MaxSmall = max(rep.MaxSmall, s.SmallPacks)
		rep.MaxPacks = max(rep.MaxPacks, s.Packs)
		rep.MaxHeapMiB = max(rep.MaxHeapMiB, s.HeapMiB)
	}
	sampler := time.NewTicker(*sample)
	walker := time.NewTicker(*walkEvery)
loop:
	for {
		select {
		case <-lctx.Done():
			break loop
		case <-sampler.C:
			record(snap())
		case <-walker.C:
			if w := walk(); w.Commits > 0 {
				rep.Walks = append(rep.Walks, w)
			}
		}
	}
	sampler.Stop()
	walker.Stop()
	wg.Wait()
	for range 3 {
		if w := walk(); w.Commits > 0 {
			rep.FinalWalks = append(rep.FinalWalks, w)
		}
	}
	record(snap())
	if *mode == "on" {
		prev := -1
		deadline := time.Now().Add(*drain)
		for time.Now().Before(deadline) {
			select {
			case <-ctx.Done():
			case <-time.After(10 * time.Second):
			}
			cur := countPacks(ctx, raw)
			if cur == prev {
				break
			}
			prev = cur
		}
		for range 3 {
			if w := walk(); w.Commits > 0 {
				rep.DrainedWalk = append(rep.DrainedWalk, w)
			}
		}
		record(snap())
	}
	spans.mu.Lock()
	for _, r := range recs {
		if r.end.Sub(r.start) < *slow {
			continue
		}
		rep.SlowCount++
		if len(rep.SlowLands) >= 60 {
			continue
		}
		sl := slowLand{AtS: r.start.Sub(start).Seconds(), Seconds: r.end.Sub(r.start).Seconds(), SwapConflict: r.conflicts1 - r.conflicts0, BucketCalls: r.calls1 - r.calls0}
		for _, sp := range spans.spans {
			if sp.end.Before(r.start) || sp.start.After(r.end) || sp.Ms < 30 {
				continue
			}
			sp.StartS = sp.start.Sub(start).Seconds()
			sl.Spans = append(sl.Spans, sp)
		}
		slices.SortFunc(sl.Spans, func(a, b spanRec) int {
			return strings.Compare(fmt.Sprintf("%012.4f", a.StartS), fmt.Sprintf("%012.4f", b.StartS))
		})
		if len(sl.Spans) > 40 {
			sl.Spans = sl.Spans[:40]
		}
		rep.SlowLands = append(rep.SlowLands, sl)
	}
	for _, sp := range spans.spans {
		if sp.Name == "vcs.tail_compact" && len(rep.TailJobs) < 4000 {
			sp.StartS = sp.start.Sub(start).Seconds()
			rep.TailJobs = append(rep.TailJobs, sp)
		}
	}
	spans.mu.Unlock()
	rep.Land, rep.LandRPC, rep.FromArrival = quant(lat), quant(landRPC), quant(fromArrival)
	rep.Offered, rep.Canceled, rep.Unstarted = offered.Load(), canceled.Load(), unstarted.Load()
	rep.LandErrors, rep.LandsDone = errs.Load(), done.Load()
	rep.Calls = map[string]int64{"get": counts.get.Load(), "get_range": counts.getRange.Load(), "version": counts.version.Load(), "create": counts.create.Load(), "delete": counts.del.Load(), "list": counts.list.Load(), "total": counts.total()}
	rep.Metrics = gatherMetrics(srv)
	enc := json.NewEncoder(os.Stdout)
	if *out != "" {
		fh, err := os.Create(*out)
		if err != nil {
			return err
		}
		defer fh.Close()
		enc = json.NewEncoder(fh)
	}
	enc.SetIndent("", " ")
	return enc.Encode(rep)
}
