package baseline

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/internal/bucket/fs"
	"github.com/majorcontext/motte/internal/server"
	mstore "github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/internal/workers"
	"github.com/majorcontext/motte/meta"
	"github.com/majorcontext/motte/meta/sqlite"
	"github.com/majorcontext/motte/signing"
)

const (
	baselineSchema  = 1
	workloadVersion = 1
	minReps         = 20
)

type baselineFlags struct {
	out           string
	seed          uint64
	dirs          int
	perDir        int
	commits       int
	reps          int
	fastReps      int
	blobMiB       int
	smallPushes   int
	ballast       int
	latency       bool
	revision      string
	listen        func(http.Handler) *httptest.Server
	backlogWait   time.Duration
	backlogTarget *int
	maintainEvery time.Duration
	scenarios     []string
}

type latencyInfo struct {
	Enabled       bool    `json:"enabled"`
	P50Ms         float64 `json:"first_byte_p50_ms"`
	P95Ms         float64 `json:"first_byte_p95_ms"`
	P99Ms         float64 `json:"first_byte_p99_ms"`
	CapMs         float64 `json:"first_byte_cap_ms"`
	BytesPerSec   float64 `json:"bytes_per_second"`
	MaxGetsInFlow int     `json:"max_gets_in_flight"`
}

type corpusInfo struct {
	Files     int   `json:"files"`
	Commits   int   `json:"commits"`
	Objects   int   `json:"objects"`
	PackBytes int   `json:"pack_bytes"`
	BlobBytes int64 `json:"large_blob_bytes"`
}

type scenarioResult struct {
	Name       string  `json:"name"`
	Reps       int     `json:"reps"`
	P50Ms      float64 `json:"p50_ms"`
	P95Ms      float64 `json:"p95_ms"`
	P99Ms      float64 `json:"p99_ms"`
	MeanMs     float64 `json:"mean_ms"`
	Gets       float64 `json:"bucket_gets"`
	GetBytes   float64 `json:"bucket_get_bytes"`
	Puts       float64 `json:"bucket_puts"`
	PutBytes   float64 `json:"bucket_put_bytes"`
	Lists      float64 `json:"bucket_lists"`
	Deletes    float64 `json:"bucket_deletes"`
	Versions   float64 `json:"bucket_versions"`
	Allocs     float64 `json:"allocs"`
	AllocBytes float64 `json:"alloc_bytes"`
	PeakRSSMiB float64 `json:"peak_rss_mib"`
	RSSScope   string  `json:"rss_scope"`
}

type configInfo struct {
	Dirs        int  `json:"dirs"`
	PerDir      int  `json:"per_dir"`
	Commits     int  `json:"commits"`
	Reps        int  `json:"reps"`
	FastReps    int  `json:"fast_reps"`
	BlobMiB     int  `json:"blob_mib"`
	SmallPushes int  `json:"small_pushes"`
	Ballast     int  `json:"ballast_pushes"`
	Latency     bool `json:"latency"`
}

type baselineReport struct {
	Schema    int              `json:"schema"`
	Workload  int              `json:"workload_version"`
	Revision  string           `json:"revision"`
	Config    configInfo       `json:"config"`
	GoVersion string           `json:"go_version"`
	OS        string           `json:"os"`
	Arch      string           `json:"arch"`
	CPUs      int              `json:"cpus"`
	Seed      uint64           `json:"seed"`
	Latency   latencyInfo      `json:"latency"`
	Corpus    corpusInfo       `json:"corpus"`
	Scenarios []scenarioResult `json:"scenarios"`
}

type measurement struct {
	d      time.Duration
	counts bucketCounts
	allocs uint64
	bytes  uint64
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(p*float64(len(sorted)) + 0.999999999)
	return sorted[min(max(rank, 1), len(sorted))-1]
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func summarizeScenario(name string, ms0 []measurement) scenarioResult {
	ds := make([]time.Duration, len(ms0))
	var sum time.Duration
	var c bucketCounts
	var allocs, bytes uint64
	for i, m := range ms0 {
		ds[i] = m.d
		sum += m.d
		c = bucketCounts{c.Gets + m.counts.Gets, c.GetBytes + m.counts.GetBytes, c.Puts + m.counts.Puts, c.PutBytes + m.counts.PutBytes, c.Lists + m.counts.Lists, c.Deletes + m.counts.Deletes, c.Versions + m.counts.Versions}
		allocs += m.allocs
		bytes += m.bytes
	}
	slices.Sort(ds)
	n := float64(max(len(ms0), 1))
	return scenarioResult{
		Name: name, Reps: len(ms0),
		P50Ms: ms(percentile(ds, 0.50)), P95Ms: ms(percentile(ds, 0.95)), P99Ms: ms(percentile(ds, 0.99)), MeanMs: ms(sum) / n,
		Gets: float64(c.Gets) / n, GetBytes: float64(c.GetBytes) / n, Puts: float64(c.Puts) / n, PutBytes: float64(c.PutBytes) / n,
		Lists: float64(c.Lists) / n, Deletes: float64(c.Deletes) / n, Versions: float64(c.Versions) / n,
		Allocs: float64(allocs) / n, AllocBytes: float64(bytes) / n,
	}
}

func currentRSS() float64 {
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if rest, ok := strings.CutPrefix(line, "VmRSS:"); ok {
			if f := strings.Fields(rest); len(f) > 0 {
				kb, _ := strconv.ParseFloat(f[0], 64)
				return kb / 1024
			}
		}
	}
	return 0
}

const rssInterval = 5 * time.Millisecond

func samplePeakRSS() func() float64 {
	stop := make(chan struct{})
	done := make(chan float64)
	go func() {
		peak := currentRSS()
		tick := time.NewTicker(rssInterval)
		defer tick.Stop()
		for {
			select {
			case <-tick.C:
				peak = max(peak, currentRSS())
			case <-stop:
				done <- max(peak, currentRSS())
				return
			}
		}
	}()
	return func() float64 {
		close(stop)
		return <-done
	}
}

type harness struct {
	f        baselineFlags
	dir      string
	meta     meta.Store
	counts   *countingBucket
	store    bucket.Store
	sg       signer
	cp       *corpus
	repoPath string
	blob     []byte
	blobSHA  string
}

type service struct {
	srv   *server.Server
	url   string
	stop  func()
	group *workers.Group
}

func (h *harness) service(ctx context.Context, cfg server.CompactionConfig, background bool) *service {
	signKey := h.sg.s
	pub := signKey.Key.Public()
	scopes := []grant.Scope{grant.ScopeNode, grant.ScopeRead, grant.ScopeWrite, grant.ScopeImport, grant.ScopeOperator, grant.ScopeMerge}
	srv := server.New(server.Config{Meta: h.meta, Bucket: h.store, Verifier: grant.NewVerifier(grant.Key{Kid: signKey.Kid, Public: pub, Scopes: scopes}), RangeCacheBytes: mstore.DefaultRangeCacheBytes, Compaction: cfg, Logger: slog.New(slog.DiscardHandler)})
	listen := h.f.listen
	if listen == nil {
		listen = httptest.NewServer
	}
	ts := listen(srv.Handler())
	s := &service{srv: srv, url: ts.URL}
	gctx, cancel := context.WithCancel(ctx)
	s.group = workers.New(gctx)
	if background {
		if err := srv.Start(s.group, true); err != nil {
			cancel()
			panic(err)
		}
	}
	s.stop = func() {
		cancel()
		_ = s.group.Drain(context.WithoutCancel(ctx))
		srv.Settle()
		ts.Close()
		srv.Close()
	}
	return s
}

func (h *harness) repoText() string { return "native:" + h.repoPath }

func (h *harness) signerFor(repo string) signer { return signer{s: h.sg.s, repo: repo} }

func (h *harness) pushCorpus(ctx context.Context, svc *service, text string, objs []gitpackObject, tip string) error {
	sg := h.signerFor(text)
	pack, idx, _ := buildPack(objs)
	sum := sha256.Sum256(pack)
	if err := sg.client(svc.url, grant.ScopeImport).ImportPack(ctx, hex.EncodeToString(sum[:]), idx, pack); err != nil {
		return err
	}
	merge := sg.client(svc.url, grant.ScopeMerge)
	gen := int64(0)
	if r, err := merge.Ref(ctx, "main"); err == nil {
		gen = r.Generation
	}
	_, err := merge.SwapRef(ctx, "main", gen, tip)
	return err
}

func (h *harness) newRepo(ctx context.Context, svc *service, name string) (string, error) {
	return h.signerFor("").client(svc.url, grant.ScopeOperator).CreateRepo(ctx, name, "baseline")
}

func (h *harness) nodeFor(ctx context.Context, svc *service, text, ws string) (*client.Client, error) {
	sg := h.signerFor(text)
	if _, err := sg.client(svc.url, grant.ScopeOperator).Claim(ctx, ws, claimRequest(text)); err != nil {
		return nil, err
	}
	return sg.nodeClient(svc.url, ws, 1), nil
}

func newHarness(ctx context.Context, f baselineFlags) (h *harness, cleanup func(), err error) {
	var undo []func()
	release := func() {
		for i := len(undo) - 1; i >= 0; i-- {
			undo[i]()
		}
	}
	defer func() {
		if err != nil {
			release()
		}
	}()
	dir, err := os.MkdirTemp("", "motte-baseline-")
	if err != nil {
		return nil, nil, err
	}
	undo = append(undo, func() { _ = os.RemoveAll(dir) })
	key, err := signing.Generate()
	if err != nil {
		return nil, nil, err
	}
	db, err := sqlite.Open(ctx, filepath.Join(dir, "meta.db"))
	if err != nil {
		return nil, nil, err
	}
	undo = append(undo, func() { _ = db.Close() })
	root, err := fs.New(filepath.Join(dir, "objects"))
	if err != nil {
		return nil, nil, err
	}
	counts := &countingBucket{Store: root.Bucket("motte")}
	var store bucket.Store = counts
	if f.latency {
		store = newLatencyBucket(counts, f.seed, timerSleep)
	}
	return &harness{f: f, dir: dir, meta: db, counts: counts, store: store, sg: signer{s: grant.Signer{Kid: "baseline", Key: key}}}, release, nil
}

func (h *harness) setup(ctx context.Context) (corpusInfo, error) {
	h.cp = buildCorpus(h.f.seed, h.f.dirs, h.f.perDir, h.f.commits)
	objs := h.cp.take()
	pack, _, _ := buildPack(objs)
	svc := h.service(ctx, server.CompactionConfig{}, false)
	defer svc.stop()
	path, err := h.newRepo(ctx, svc, "baseline")
	if err != nil {
		return corpusInfo{}, err
	}
	h.repoPath = path
	if err := h.pushCorpus(ctx, svc, h.repoText(), objs, h.cp.tip); err != nil {
		return corpusInfo{}, err
	}
	if h.f.blobMiB > 0 {
		h.blob, h.blobSHA = largeBlob(h.f.blobMiB<<20, h.f.seed)
		node, err := h.nodeFor(ctx, svc, h.repoText(), "ws-setup")
		if err != nil {
			return corpusInfo{}, err
		}
		if err := node.PutBlob(ctx, h.blobSHA, int64(len(h.blob)), bytesReader(h.blob)); err != nil {
			return corpusInfo{}, err
		}
	}
	return corpusInfo{Files: len(h.cp.files), Commits: len(h.cp.commits), Objects: len(objs), PackBytes: len(pack), BlobBytes: int64(len(h.blob))}, nil
}

type timer struct {
	h      *harness
	start  time.Time
	counts bucketCounts
	ms     runtime.MemStats
}

func (t *timer) begin() {
	runtime.GC()
	runtime.ReadMemStats(&t.ms)
	t.counts = t.h.counts.snapshot()
	t.start = time.Now()
}

func (t *timer) end() measurement {
	d := time.Since(t.start)
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	return measurement{d: d, counts: t.h.counts.snapshot().sub(t.counts), allocs: after.Mallocs - t.ms.Mallocs, bytes: after.TotalAlloc - t.ms.TotalAlloc}
}

type scenario struct {
	name string
	fast bool
	run  func(ctx context.Context, h *harness, reps int) ([]measurement, error)
}

func Run(ctx context.Context, args []string) error {
	fs2 := flag.NewFlagSet("baseline", flag.ContinueOnError)
	var f baselineFlags
	var names, latency string
	fs2.StringVar(&f.out, "out", "", "file for the JSON report; empty writes to standard output")
	fs2.Uint64Var(&f.seed, "seed", 1, "seed of the corpus and of the latency draws")
	fs2.IntVar(&f.dirs, "dirs", 40, "directories of the corpus")
	fs2.IntVar(&f.perDir, "per-dir", 50, "files in each directory")
	fs2.IntVar(&f.commits, "commits", 300, "commits of history")
	fs2.IntVar(&f.reps, "reps", 30, "repetitions of a scenario that starts a service (at least 20)")
	fs2.IntVar(&f.fastReps, "fast-reps", 200, "repetitions of a scenario on a warm service (at least 20)")
	fs2.IntVar(&f.blobMiB, "blob-mib", 32, "size of the large blob in MiB (17 to 256)")
	fs2.IntVar(&f.smallPushes, "small-pushes", 48, "small pushes that make the maintenance backlog and the repository that is deleted (at least 1)")
	fs2.IntVar(&f.ballast, "ballast-pushes", 2000, "small pushes of another repository that fill the bucket of repo_delete_shared_bucket (at least 1)")
	fs2.StringVar(&f.revision, "revision", "", "revision of the service that the report records; empty reads the build information")
	fs2.StringVar(&latency, "latency", "on", "on adds the first-byte and transfer latency of an object store to each bucket read; off adds none")
	fs2.StringVar(&names, "scenarios", "all", "comma-separated scenario names, or all")
	if err := fs2.Parse(args); err != nil {
		return err
	}
	if f.reps < minReps || f.fastReps < minReps {
		return fmt.Errorf("-reps and -fast-reps need at least %d repetitions", minReps)
	}
	if f.blobMiB < 17 || f.blobMiB > 256 {
		return errors.New("-blob-mib is from 17 to 256")
	}
	if f.dirs < 1 || f.perDir < 1 || f.commits < 1 {
		return errors.New("-dirs, -per-dir and -commits are at least 1")
	}
	if f.smallPushes < 1 || f.ballast < 1 {
		return errors.New("-small-pushes and -ballast-pushes are at least 1")
	}
	switch latency {
	case "on", "off":
		f.latency = latency == "on"
	default:
		return errors.New("-latency is on or off")
	}
	all := scenarios()
	if names != "all" {
		for _, n := range strings.Split(names, ",") {
			if !slices.ContainsFunc(all, func(s scenario) bool { return s.name == n }) {
				return fmt.Errorf("unknown scenario %q", n)
			}
			f.scenarios = append(f.scenarios, n)
		}
	}
	rep, err := measureBaseline(ctx, f, all)
	if err != nil {
		return err
	}
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	printBaseline(os.Stderr, rep)
	if f.out == "" {
		_, err = os.Stdout.Write(raw)
		return err
	}
	return os.WriteFile(f.out, raw, 0o644)
}

func measureBaseline(ctx context.Context, f baselineFlags, all []scenario) (baselineReport, error) {
	h, cleanup, err := newHarness(ctx, f)
	if err != nil {
		return baselineReport{}, err
	}
	defer cleanup()
	info, err := h.setup(ctx)
	if err != nil {
		return baselineReport{}, fmt.Errorf("setup: %w", err)
	}
	rep := baselineReport{
		Schema: baselineSchema, Workload: workloadVersion, Revision: revisionOf(f), Config: configInfo{f.dirs, f.perDir, f.commits, f.reps, f.fastReps, f.blobMiB, f.smallPushes, f.ballast, f.latency}, GoVersion: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU(), Seed: f.seed, Corpus: info,
		Latency: latencyInfo{Enabled: f.latency, P50Ms: ms(latencyP50), P95Ms: ms(latencyP95), P99Ms: ms(latencyP99), CapMs: ms(latencyCap), BytesPerSec: latencyBytesPS, MaxGetsInFlow: latencyMaxGets},
	}
	for _, sc := range all {
		if len(f.scenarios) > 0 && !slices.Contains(f.scenarios, sc.name) {
			continue
		}
		reps := f.reps
		if sc.fast {
			reps = f.fastReps
		}
		runtime.GC()
		stopRSS := samplePeakRSS()
		ms0, err := sc.run(ctx, h, reps)
		peak := stopRSS()
		if err != nil {
			return baselineReport{}, fmt.Errorf("scenario %s: %w", sc.name, err)
		}
		r := summarizeScenario(sc.name, ms0)
		r.PeakRSSMiB, r.RSSScope = peak, "sampled VmRSS of the process every 5 ms during the scenario"
		rep.Scenarios = append(rep.Scenarios, r)
	}
	return rep, nil
}

func revisionOf(f baselineFlags) string {
	if f.revision != "" {
		return f.revision
	}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	for _, kv := range info.Settings {
		if kv.Key == "vcs.revision" {
			return kv.Value
		}
	}
	return "unknown"
}

func printBaseline(w io.Writer, rep baselineReport) {
	fmt.Fprintf(w, "%-22s %5s %9s %9s %9s %8s %10s %9s %10s %7s\n", "scenario", "reps", "p50 ms", "p95 ms", "p99 ms", "gets", "get MiB", "allocs", "alloc MiB", "rss MiB")
	for _, s := range rep.Scenarios {
		fmt.Fprintf(w, "%-22s %5d %9.1f %9.1f %9.1f %8.1f %10.2f %9.0f %10.2f %7.0f\n", s.Name, s.Reps, s.P50Ms, s.P95Ms, s.P99Ms, s.Gets, s.GetBytes/(1<<20), s.Allocs, s.AllocBytes/(1<<20), s.PeakRSSMiB)
	}
}
