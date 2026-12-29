// Package server is the HTTP surface of the store: the store plane that the
// node daemon and the jj backend call, and the control plane of the caller.
package server

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity"
	"go.majorcontext.com/motte/identity/devicekey"
	"go.majorcontext.com/motte/identity/usertoken"
	"go.majorcontext.com/motte/internal/access"
	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/search/trigram"
)

// Config is the dependencies of a Server. New builds the object service from Meta and Bucket, so every composition
// shares one graph.
type Config struct {
	Meta     meta.Store
	Bucket   bucket.Store
	Verifier *grant.Verifier
	// Identity, when set, verifies a person on the git routes and the creation of a repository, and Rules give that
	// person a scope. A grant is tried first, then Identity with Rules, then the per-user tokens of Meta.
	Identity identity.Verifier
	Rules    identity.Rules
	// DeviceKeys, when set, verifies a grant signed by a registered device key or by an agent key that a device key
	// delegated to. It is tried before Identity, and it reaches only the git routes, the list of repositories, the
	// person routes outside the store plane and, with a read grant, the routes of keyReads.
	DeviceKeys *devicekey.Verifier
	Logger     *slog.Logger
	// Now is the clock of grant expiry and the root commit. It defaults to time.Now.
	Now func() time.Time
	// MetricsApart leaves GET /metrics out of Handler, for a caller that serves Metrics on another listener.
	MetricsApart bool
	// Events tunes the delivery and the retention of ref events. Zero values take the defaults.
	Events EventsConfig
	// Lands tunes the batched land. Zero values take the defaults.
	Lands LandsConfig
	// Compaction tunes Compact. Zero values take the defaults.
	Compaction CompactionConfig
	// RangeCacheBytes is the memory of the cache of pack ranges that requests share. Zero turns the cache off.
	RangeCacheBytes int64
	// Limits are the size limits of the requests. Zero fields take the defaults.
	Limits Limits
	// Homes are the other servers that may own the refs of a repository, by name. The server reads the refs of such a
	// repository there and copies the commits that it lacks.
	Homes map[string]Home
	// Audience is the public URL of this server. A grant of another server names it exactly, and any other grant may name
	// it. Empty refuses every grant that names an audience.
	Audience string
	// WalkRefs are the refs whose default commit walk the service computes after each move. Nil means the default
	// branch; an empty list turns the precompute off.
	WalkRefs    []string
	Search      bool
	SmallCommit bool
	// HistoryPack registers GET /v1/vcs/history-pack/{sha}. Without it the route answers 404, as on a service that is
	// older than the route, and a node reads objects one at a time.
	HistoryPack  bool
	History      bool
	NativeWrites func(store.Repo) bool
	// NativeConvert lets maintenance convert the oldest native layers of a repository to git layers.
	NativeConvert bool
	// SearchScratch is the directory under which a search index job writes its scratch files, and SearchScratchBytes
	// the most bytes that one job writes there. They default to os.TempDir() and 2 GiB.
	SearchScratch      string
	SearchScratchBytes int64
	// NodeKeys accepts a placement in a claim, and the keys of nodes, for which it needs DeviceKeys. Without it such a
	// claim is refused, so that no caller relies on a fence that a replica does not have.
	NodeKeys bool
	// Warm makes the server answer /ready with 503 until Warm has opened every pack index.
	Warm bool
	// Clock paces the retry of Warm. It defaults to the real clock.
	Clock clock.Clock
	// AfterPositionPass, when set, runs after each backfill pass of Run.
	AfterPositionPass func()
}

// Home is another server, at URL. Signer mints the grants of the calls to it.
type Home struct {
	URL    string
	Signer grant.Signer
}

type Server struct {
	homes          *homePeers
	limits         Limits
	walkRefs       map[string]bool
	maintaining    atomic.Bool
	scratch        *scratchRoot
	searchRunLimit int64
	search         bool
	historyPack    bool
	small          smallstore.Store
	admission      *smallAdmission
	noLive         map[string]bool
	nodeKeys       bool
	history        bool
	hmetrics       *historyMetrics
	hpool          *histPool
	tips           searchTips
	layerReaders   *trigram.Readers
	index          meta.Store
	objects        objects
	bearer         authenticate
	bearerGit      authenticate
	deviceKeys     *devicekey.Verifier
	verifier       *grant.Verifier
	audience       string
	gitHuman       access.Authenticator
	personAuth     access.Authenticator
	personRepoAuth access.Authenticator
	namer          access.Namer
	logger         *slog.Logger
	now            func() time.Time
	events         EventsConfig
	lands          LandsConfig
	compaction     CompactionConfig
	maint          maintState
	maintain       func(context.Context, store.Repo, store.Budgets) (store.Result, error)
	sweepPage      atomic.Int64
	landing        landing
	hub            *landHub
	wake           chan struct{}
	clock          clock.Clock
	cold           atomic.Bool
	afterPass      func()
	gone           boundedSet
	evicted        boundedSet
	pending        atomic.Int64
	finished       atomic.Int64
	leaseWait      prometheus.Histogram

	requests *prometheus.CounterVec
	latency  *prometheus.HistogramVec
	// nodeCalls counts the requests of nodes whose claim held, by the key that signed the grant.
	nodeCalls *prometheus.CounterVec
	searches  *searchMetrics
	// regexes bounds the searches of one caller that run a regular expression at one time.
	regexes  *ownerGate
	registry *prometheus.Registry
	mux      *http.ServeMux
	routes   []routeScopes
	// readers and smallReaders hold a value for each upload whose body is read or waits for its memory.
	readers, smallReaders *places
	// requestReaders holds one for each JSON body that is read. fetchReaders and smallFetchReaders hold one for each
	// body of a fetch that is read or waits for its reservation.
	requestReaders, fetchReaders, smallFetchReaders *places
	memory                                          *memoryGate
	// largePuts holds a value for each large blob whose body is being read.
	largePuts *places
	// chunkPuts holds a value for each layer chunk that is being stored. Its callers are repositories.
	chunkPuts *places
	// largeFetches holds a value for each fetch that passed fetchLarge.
	largeFetches *places
	// warmers holds a value for each land that is warming its objects.
	warmers chan struct{}
}

// New returns a Server over the metadata of cfg.Meta and the object store cfg.Bucket.
func New(cfg Config) *Server {
	readLatency := prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "motte_bucket_read_duration_seconds", Help: "Time of reads from the bucket, by read kind.", Buckets: prometheus.ExponentialBuckets(0.005, 2, 14)}, []string{"op"})
	readErrors := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "motte_bucket_read_errors_total", Help: "Failed reads from the bucket, by kind of failure."}, []string{"kind"})
	for _, k := range []string{bucket.KindTimeout, bucket.Kind5xx, bucket.KindOther} {
		readErrors.WithLabelValues(k)
	}
	metered := bucket.Observe(cfg.Bucket, func(op string, d time.Duration, err error) {
		if kind, failed := bucket.ErrorKind(err); failed {
			readErrors.WithLabelValues(kind).Inc()
		} else if err == nil {
			readLatency.WithLabelValues(op).Observe(d.Seconds())
		}
	})
	limits := cfg.Limits.withDefaults()
	var small smallstore.Store
	var smallOpts []store.Option
	if cfg.SmallCommit {
		sm, ok := cfg.Meta.(smallstore.Store)
		if !ok {
			panic("server: SmallCommit needs a meta store that implements smallstore.Store")
		}
		small, smallOpts = sm, []store.Option{store.WithSmall(sm)}
	}
	var s *Server
	var kept func(ctx context.Context, repo store.Repo, ref string, gen int64, tip gitpack.SHA)
	if cfg.Search {
		kept = func(ctx context.Context, repo store.Repo, ref string, gen int64, tip gitpack.SHA) {
			s.indexSearch(ctx, repo, ref, gen, tip)
		}
	}
	s = &Server{limits: limits, index: cfg.Meta, objects: store.New(metered, cfg.Meta, store.WithClock(clock.Or(cfg.Clock)), store.WithGrace(cfg.Compaction.withDefaults().Grace), store.WithRangeCache(cfg.RangeCacheBytes), store.WithLogger(cfg.Logger), store.WithKept(kept), store.WithNativeWrites(cfg.NativeWrites), store.WithNativeConvert(cfg.NativeConvert), store.WithHistoryLimits(limits.History), store.WithOptions(smallOpts)), compaction: cfg.Compaction.withDefaults(), logger: cfg.Logger, now: cfg.Now, readers: newPlaces(uploadReaders), smallReaders: newPlaces(smallUploadReaders), requestReaders: newPlaces(requestReaders), fetchReaders: newPlaces(fetchReaders), smallFetchReaders: newPlaces(smallFetchReaders), memory: newMemoryGate(), regexes: newOwnerGate(searchRegexes()), largePuts: newPlaces(largePutSlots), chunkPuts: newPlaces(chunkSlots), largeFetches: newPlaces(limits.FetchSlots), warmers: make(chan struct{}, landWarmers), wake: make(chan struct{}, 1), clock: clock.Or(cfg.Clock), search: cfg.Search, history: cfg.History, historyPack: cfg.HistoryPack, small: small, admission: newSmallAdmission(limits.SmallAdmission), noLive: map[string]bool{}, nodeKeys: cfg.NodeKeys, scratch: newScratchRoot(cfg.SearchScratch, cfg.SearchScratchBytes), searchRunLimit: searchRunLimit}
	s.maintain = s.objects.MaintainWithin
	s.cold.Store(cfg.Warm)
	s.afterPass = cfg.AfterPositionPass
	refs := cfg.WalkRefs
	if refs == nil {
		refs = []string{repos.DefaultBranch}
	}
	s.walkRefs = make(map[string]bool, len(refs))
	for _, r := range refs {
		s.walkRefs[r] = true
	}
	if s.now == nil {
		s.now = time.Now
	}
	verifier := cfg.Verifier
	if cfg.Audience != "" {
		verifier = verifier.At(cfg.Audience)
	}
	bearerAuth := access.Grant{Verifier: verifier, Now: s.now, Token: bearerToken}
	s.bearer = func(r *http.Request) (grant.Claims, error) { return bearerAuth.Authenticate(r, "") }
	var nodeNames access.Namer
	if cfg.NodeKeys {
		if cfg.DeviceKeys == nil {
			panic("server: NodeKeys needs DeviceKeys")
		}
		s.bearer = s.orNode(s.bearer)
		nodeNames = nodeNamer(s.nodeClaims)
	}
	s.verifier = verifier
	gitAuth := access.Grant{Verifier: verifier, Now: s.now, Token: gitToken}
	s.bearerGit = func(r *http.Request) (grant.Claims, error) { return gitAuth.Authenticate(r, "") }
	var human access.Authenticator
	if cfg.Identity != nil {
		human = access.Human{Verifier: cfg.Identity, Rules: cfg.Rules}
	}
	var key access.Authenticator
	var keyNames access.Namer
	s.deviceKeys, s.audience = cfg.DeviceKeys, cfg.Audience
	if cfg.DeviceKeys != nil {
		k := access.Key{Verifier: cfg.DeviceKeys, Seen: noteActor}
		key, keyNames = k, k
	}
	if s.logger == nil {
		s.logger = slog.New(slog.DiscardHandler)
	}
	userTokens := tokenStore{meta: cfg.Meta, clock: s.clock, log: s.logger, turns: make(chan struct{}, tokenLookups)}
	s.gitHuman = access.Chain(key, human, access.UserToken{Verifier: usertoken.Verifier{Store: userTokens, Now: s.now, Token: gitToken}})
	s.personRepoAuth = access.Chain(key, human, access.UserToken{Verifier: usertoken.Verifier{Store: userTokens, Now: s.now, Token: bearerToken}})
	s.personAuth = access.Chain(human, access.UserToken{Verifier: usertoken.Verifier{Store: userTokens, Now: s.now, Token: bearerToken}})
	var humanNames access.Namer
	if cfg.Identity != nil {
		humanNames = access.Human{Verifier: cfg.Identity, Rules: cfg.Rules}
	}
	s.namer = access.ChainNamers(bearerAuth, nodeNames, keyNames, humanNames, access.UserToken{Verifier: usertoken.Verifier{Store: userTokens, Now: s.now, Token: bearerToken}})
	s.events = cfg.Events.withDefaults()
	s.lands = cfg.Lands.withDefaults()
	s.hub = newLandHub()
	s.landing = landing{waiters: map[landWaiter][]chan landOutcome{}}
	s.registry = prometheus.NewRegistry()
	s.requests = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "motte_http_requests_total", Help: "Requests by route and status."}, []string{"route", "status"})
	s.latency = prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "motte_http_request_duration_seconds", Help: "Request time by route.", Buckets: append(slices.Clone(prometheus.DefBuckets), 30, 60, 120, 300, 600, 1800, 3600)}, []string{"route"})
	s.nodeCalls = prometheus.NewCounterVec(prometheus.CounterOpts{Name: "motte_node_requests_total", Help: "Requests with a node grant whose claim held, by the key that signed it (shared or node) and whether the workspace is bound to a node."}, []string{"key", "bound"})
	s.registry.MustRegister(s.requests, s.latency, s.nodeCalls, readLatency, readErrors, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	s.searches = newSearchMetrics(s.registry)
	s.hmetrics = newHistoryMetrics(s.registry)
	s.hpool = newHistPool(s.limits.HistoryRanges, s.hmetrics)
	s.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "motte_search_scratch_bytes", Help: "Scratch bytes that the running search index jobs wrote and have not removed."}, func() float64 { return float64(s.scratch.live.Load()) }))
	if cfg.Search {
		s.layerReaders = trigram.NewReaders(searchReaderBytes, searchRangeBytes)
	}
	if h, ok := cfg.Bucket.(interface{ HedgeStats() bucket.HedgeStats }); ok {
		for _, m := range []struct {
			name, help string
			get        func(bucket.HedgeStats) int64
		}{
			{"motte_bucket_hedges_total", "Duplicate reads started on a slow bucket read.", func(h bucket.HedgeStats) int64 { return h.Hedges }},
			{"motte_bucket_hedge_wins_total", "Duplicate reads whose answer came before the first read's.", func(h bucket.HedgeStats) int64 { return h.Wins }},
			{"motte_bucket_hedges_skipped_total", "Slow bucket reads that got no duplicate for lack of a token or budget.", func(h bucket.HedgeStats) int64 { return h.Skipped }},
		} {
			s.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: m.name, Help: m.help}, func() float64 { return float64(m.get(h.HedgeStats())) }))
		}
	}
	s.registerCacheMetrics()
	s.homes = newHomePeers(cfg, s.limits, s.registry, s.now, s.clock)

	s.mux = http.NewServeMux()
	s.registerStorePlane(s.mux)
	s.registerControlPlane(s.mux)
	s.registerGit(s.mux)
	s.open("GET /health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	s.open("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if s.cold.Load() || s.index.Ping(ctx) != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	if !cfg.MetricsApart {
		s.open("GET /metrics", s.Metrics().ServeHTTP)
	}
	return s
}

func (s *Server) open(pattern string, h http.HandlerFunc) {
	s.routes = append(s.routes, routeScopes{pattern: pattern})
	s.mux.HandleFunc(pattern, h)
}

// notify wakes the delivery worker of this replica. It never blocks, and a wake that is already pending covers this one.
func (s *Server) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// Handler returns the handler of every route. An unknown path or method answers with the error envelope.
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		_ = bodyDeadline(w, r, s.limits.BodyTimeout)
		h, pattern := s.mux.Handler(r)
		if pattern != "" {
			s.serveStalled(s.mux, w, r)
			return
		}
		probe := &statusProbe{header: w.Header()}
		h.ServeHTTP(probe, r)
		code := api.CodeNotFound
		if probe.status == http.StatusMethodNotAllowed {
			code = api.CodeMethodNotAllowed
		}
		s.writeError(w, code, http.StatusText(probe.status), nil)
	})
}

// statusProbe records the status that a mux error handler picks and drops its body.
type statusProbe struct {
	header http.Header
	status int
}

func (p *statusProbe) Header() http.Header         { return p.header }
func (p *statusProbe) WriteHeader(status int)      { p.status = status }
func (p *statusProbe) Write(b []byte) (int, error) { return len(b), nil }

func bearerToken(r *http.Request) string {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok {
		return ""
	}
	return tok
}

func (s *Server) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// Metrics returns the handler that serves the metrics to Prometheus.
func (s *Server) Metrics() http.Handler {
	return promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{})
}

// Registry returns the metrics that /metrics serves, so an exporter can read the same values.
func (s *Server) Registry() prometheus.Gatherer { return s.registry }

func (s *Server) registerCacheMetrics() {
	counter := func(name, help string, f func(store.CacheStats) int64) {
		s.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help}, func() float64 { return float64(f(s.objects.CacheStats())) }))
	}
	gauge := func(name, help string, f func(store.CacheStats) int64) {
		s.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, func() float64 { return float64(f(s.objects.CacheStats())) }))
	}
	counter("motte_pack_cache_hits_total", "Pack opens served by an open pack.", func(c store.CacheStats) int64 { return c.Hits })
	counter("motte_pack_cache_misses_total", "Pack opens that made a new open pack.", func(c store.CacheStats) int64 { return c.Misses })
	counter("motte_pack_cache_evictions_total", "Open packs evicted for the byte budget.", func(c store.CacheStats) int64 { return c.Evictions })
	counter("motte_bucket_index_read_bytes_total", "Bytes of index layers read from the bucket.", func(c store.CacheStats) int64 { return c.IndexBytes })
	counter("motte_bucket_range_reads_total", "Range reads of packs from the bucket.", func(c store.CacheStats) int64 { return c.RangeReads })
	counter("motte_bucket_range_read_bytes_total", "Bytes of range reads of packs from the bucket.", func(c store.CacheStats) int64 { return c.RangeBytes })
	counter("motte_range_cache_hits_total", "Range reads served by the range cache.", func(c store.CacheStats) int64 { return c.RangeCacheHits })
	counter("motte_range_cache_misses_total", "Range reads that the range cache did not hold.", func(c store.CacheStats) int64 { return c.RangeCacheMisses })
	counter("motte_range_cache_evictions_total", "Ranges evicted for the byte budget of the range cache.", func(c store.CacheStats) int64 { return c.RangeCacheEvictions })
	gauge("motte_range_cache_bytes", "Bytes charged to the range cache.", func(c store.CacheStats) int64 { return c.RangeCacheBytes })
	counter("motte_index_cache_hits_total", "Lookups of a block of records, a graph or sizes served by the layer cache or the stream block cache.", func(c store.CacheStats) int64 { return c.IndexHits })
	counter("motte_index_cache_misses_total", "Lookups of a block of records, a graph or sizes that read the bucket, also for a blob stream.", func(c store.CacheStats) int64 { return c.IndexMisses })
	counter("motte_index_cache_evictions_total", "Blocks, graphs and sizes evicted for the byte budget of the layer cache.", func(c store.CacheStats) int64 { return c.IndexEvictions })
	gauge("motte_index_cache_bytes", "Bytes charged to the layer cache.", func(c store.CacheStats) int64 { return c.IndexResident })
	counter("motte_handle_cache_hits_total", "Lookups of a layer handle served by the handle cache.", func(c store.CacheStats) int64 { return c.HandleHits })
	counter("motte_handle_cache_loads_total", "Layer handles loaded from the bucket.", func(c store.CacheStats) int64 { return c.HandleLoads })
	counter("motte_handle_cache_evictions_total", "Layer handles evicted for the byte budget of the handle cache.", func(c store.CacheStats) int64 { return c.HandleEvictions })
	gauge("motte_handle_cache_bytes", "Bytes charged to the handle cache.", func(c store.CacheStats) int64 { return c.HandleResident })
	counter("motte_stream_block_cache_evictions_total", "Blocks that blob streams read, evicted for the byte budget of the stream block cache.", func(c store.CacheStats) int64 { return c.StreamBlockEvictions })
	gauge("motte_stream_block_cache_bytes", "Bytes charged to the stream block cache.", func(c store.CacheStats) int64 { return c.StreamBlockResident })
	gauge("motte_pack_cache_open_packs", "Packs in the open-pack cache.", func(c store.CacheStats) int64 { return c.OpenPacks })
	gauge("motte_pack_cache_open_bytes", "Bytes charged to the open-pack cache.", func(c store.CacheStats) int64 { return c.OpenBytes })
	s.leaseWait = prometheus.NewHistogram(prometheus.HistogramOpts{Name: "motte_land_lease_wait_seconds", Help: "Time that a land leader of this replica waited for a lease that another replica held, until it claimed the ref.", Buckets: []float64{0.1, 0.5, 1, 2, 5, 8, 10, 12, 15, 30, 60}})
	s.registry.MustRegister(s.leaseWait)
	s.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "motte_repo_deletions_pending", Help: "Repositories that the last delete pass found unfinished."}, func() float64 { return float64(s.pending.Load()) }))
	s.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "motte_repo_deletes_finished_total", Help: "Repository deletes that this replica finished."}, func() float64 { return float64(s.finished.Load()) }))
	mcounter := func(name, help string, f func(store.MaintStats) int64) {
		s.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help}, func() float64 { return float64(f(s.objects.MaintStats())) }))
	}
	mgauge := func(name, help string, f func(store.MaintStats) int64) {
		s.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: name, Help: help}, func() float64 { return float64(f(s.objects.MaintStats())) }))
	}
	mcounter("motte_compaction_runs_total", "Compactions of packs into one pack.", func(m store.MaintStats) int64 { return m.CompactRuns })
	mcounter("motte_compaction_bytes_total", "Bytes of the packs that compaction wrote.", func(m store.MaintStats) int64 { return m.CompactBytes })
	mcounter("motte_compaction_objects_total", "Objects that compaction copied.", func(m store.MaintStats) int64 { return m.CompactObjects })
	mcounter("motte_layer_merge_runs_total", "Merges of layers into one layer.", func(m store.MaintStats) int64 { return m.MergeRuns })
	mcounter("motte_layer_merge_objects_total", "Records that layer merges read.", func(m store.MaintStats) int64 { return m.MergeObjects })
	for _, t := range []struct {
		mode string
		of   func(store.MaintStats) int64
	}{{"async", func(m store.MaintStats) int64 { return m.TailMergesAsync }}, {"inline", func(m store.MaintStats) int64 { return m.TailMergesInline }}} {
		s.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "motte_tail_merges_total", Help: "Writes that left a tail of layers to merge, by mode: async (the merge runs after the write returns) or inline (the tail passed the bound, and the write waits for the merge).", ConstLabels: prometheus.Labels{"mode": t.mode}}, func() float64 { return float64(t.of(s.objects.MaintStats())) }))
	}
	mcounter("motte_retired_files_deleted_total", "Retired pack and layer files deleted after their grace.", func(m store.MaintStats) int64 { return m.Deleted })
	for _, y := range []struct {
		reason string
		of     func(store.MaintStats) int64
	}{{"time", func(m store.MaintStats) int64 { return m.YieldTime }}, {"pass", func(m store.MaintStats) int64 { return m.YieldPass }}, {"files", func(m store.MaintStats) int64 { return m.YieldFiles }}, {"prune", func(m store.MaintStats) int64 { return m.YieldPrune }}, {"memory", func(m store.MaintStats) int64 { return m.YieldMemory }}} {
		s.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "motte_maintenance_yields_total", Help: "Maintenance steps that stopped before their work ended, by the budget that was spent; memory counts the steps that found too little of it free.", ConstLabels: prometheus.Labels{"reason": y.reason}}, func() float64 { return float64(y.of(s.objects.MaintStats())) }))
	}
	for i, name := range store.StepNames {
		l := prometheus.Labels{"step": name}
		s.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "motte_maintenance_step_seconds_total", Help: "Time that maintenance steps took, including the wait for the repository lock, by step.", ConstLabels: l}, func() float64 { return float64(s.objects.MaintStats().StepNanos[i]) / 1e9 }))
		s.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "motte_maintenance_steps_total", Help: "Maintenance steps that ran, by step.", ConstLabels: l}, func() float64 { return float64(s.objects.MaintStats().StepRuns[i]) }))
	}
	mcounter("motte_maintenance_blocked_total", "Steps that found no run to do while a cut-off had shrunk their budget.", func(m store.MaintStats) int64 { return m.Blocked })
	mcounter("motte_maintenance_failures_total", "Maintenance passes of a repository that failed.", func(m store.MaintStats) int64 { return m.Failures })
	for i, step := range store.ManifestSteps {
		l := prometheus.Labels{"step": step}
		s.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "motte_manifest_swaps_total", Help: "Compare-and-swap writes of a manifest, by the step that made them: add (a write adds a pack) or replace (maintenance replaces layers).", ConstLabels: l}, func() float64 { return float64(s.objects.MaintStats().ManifestSwaps[i]) }))
		s.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: "motte_manifest_swap_conflicts_total", Help: "Writes of a manifest that lost the compare-and-swap and ran again, by step.", ConstLabels: l}, func() float64 { return float64(s.objects.MaintStats().ManifestConflicts[i]) }))
	}
	mgauge("motte_manifest_layers_max", "Most layers of any repository that maintenance has seen.", func(m store.MaintStats) int64 { return m.LayersMax })
	mgauge("motte_manifest_layers_sum", "Layers of all repositories that maintenance has seen.", func(m store.MaintStats) int64 { return m.LayersSum })
	s.registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "motte_retired_oldest_due_age_seconds", Help: "Age of the oldest retired file that is past the grace and that a collection has not deleted yet, over the repositories."}, func() float64 { return s.objects.MaintStats().OldestDue.Seconds() }))
	mgauge("motte_kept_walks_last_cycle", "Kept commit walks and tree indexes that the last complete prune cycle of each repository read, over the repositories.", func(m store.MaintStats) int64 { return m.KeptWalksLastCycle })
	mcounter("motte_kept_walks_pruned_total", "Delete calls of the prune that the bucket accepted for kept commit walks and tree indexes; two replicas that delete one object both count it.", func(m store.MaintStats) int64 { return m.WalksPruned })
	mgauge("motte_manifest_repos", "Repositories that maintenance has seen.", func(m store.MaintStats) int64 { return m.Repos })
	mgauge("motte_manifest_native_layers_sum", "Native layers of the repositories, as maintenance last read their manifests.", func(m store.MaintStats) int64 { return m.NativeLayersSum })
	mgauge("motte_manifest_native_layers_max", "Most native layers of one repository, as maintenance last read the manifests.", func(m store.MaintStats) int64 { return m.NativeLayersMax })
	s.registerNativeMetrics()
}

func (s *Server) registerNativeMetrics() {
	counter := func(name, help string, l prometheus.Labels, f func(store.NativeStats) int64) {
		s.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help, ConstLabels: l}, func() float64 { return float64(f(s.objects.NativeStats())) }))
	}
	s.registry.MustRegister(newNativeRepos(s.objects))
	counter("motte_native_write_objects_total", "Objects of the writes that stored a native layer.", nil, func(n store.NativeStats) int64 { return n.WriteObjects })
	counter("motte_native_write_bytes_total", "Bytes of the native files that writes stored.", nil, func(n store.NativeStats) int64 { return n.WriteBytes })
	counter("motte_native_record_reads_total", "Reads of a whole native record of an object, by source: the read-ahead buffer of the request or a read of the record.", prometheus.Labels{"source": "ahead"}, func(n store.NativeStats) int64 { return n.AheadReads })
	counter("motte_native_record_reads_total", "Reads of a whole native record of an object, by source: the read-ahead buffer of the request or a read of the record.", prometheus.Labels{"source": "body"}, func(n store.NativeStats) int64 { return n.BodyReads })
	counter("motte_native_prefetch_skipped_total", "Native entries that a read ahead left out for its bound on bytes.", nil, func(n store.NativeStats) int64 { return n.AheadSkipped })
	counter("motte_walk_read_ahead_off_total", "Commit walks whose read ahead by the graph turned itself off.", nil, func(n store.NativeStats) int64 { return n.AheadOff })
	counter("motte_import_graph_gaps_total", "Commits of imported packs that got no graph record, by reason: the pack passed the limits of a graph.", prometheus.Labels{"reason": "cap"}, func(n store.NativeStats) int64 { return n.GraphCapGaps })
	counter("motte_native_conversions_total", "Conversions of native layers to git layers.", nil, func(n store.NativeStats) int64 { return n.Conversions })
	counter("motte_native_convert_bytes_total", "Bytes of the packs that conversions of native layers wrote, by class.", prometheus.Labels{"class": "meta"}, func(n store.NativeStats) int64 { return n.ConvertMeta })
	counter("motte_native_convert_bytes_total", "Bytes of the packs that conversions of native layers wrote, by class.", prometheus.Labels{"class": "blob"}, func(n store.NativeStats) int64 { return n.ConvertBlob })
	counter("motte_native_convert_bytes_total", "Bytes of the packs that conversions of native layers wrote, by class.", prometheus.Labels{"class": "large"}, func(n store.NativeStats) int64 { return n.ConvertLarge })
	counter("motte_native_convert_discards_total", "Conversions of native layers that discarded their uploads.", nil, func(n store.NativeStats) int64 { return n.ConvertDiscards })
	counter("motte_native_convert_barriers_total", "Conversions of native layers that started after a damaged native layer.", nil, func(n store.NativeStats) int64 { return n.ConvertBarriers })
	counter("motte_native_copy_runs_total", "Runs of native files that the pack write of a fetch read.", nil, func(n store.NativeStats) int64 { return n.CopyRuns })
	counter("motte_native_copy_run_bytes_total", "Bytes of the runs of native files that the pack write of a fetch read.", nil, func(n store.NativeStats) int64 { return n.CopyRunBytes })
	counter("motte_native_copy_objects_total", "Objects of native records that the pack write of a fetch got whole and deflated.", nil, func(n store.NativeStats) int64 { return n.CopyObjects })
	counter("motte_native_copy_bytes_total", "Logical bytes of the objects of native records that the pack write of a fetch got whole.", nil, func(n store.NativeStats) int64 { return n.CopyBytes })
	hcounter := func(name, help string, f func(store.HistoryStats) int64) {
		s.registry.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Name: name, Help: help}, func() float64 { return float64(f(s.objects.HistoryStats())) }))
	}
	hcounter("motte_history_builds_total", "History pack builds that the service started.", func(h store.HistoryStats) int64 { return h.Builds })
	hcounter("motte_history_joins_total", "History pack requests that joined a build of the same inputs.", func(h store.HistoryStats) int64 { return h.Joins })
	hcounter("motte_history_busy_total", "History pack builds that answered 503 vcs_busy: no slot, or a newest commit that passes the bounds of a build.", func(h store.HistoryStats) int64 { return h.Busy })
	hcounter("motte_history_cut_total", "History pack answers that the bounds cut from the oldest end.", func(h store.HistoryStats) int64 { return h.Cut })
	hcounter("motte_history_trees_alone_total", "Trees that a history plan read alone, because the prefetch of their slice no longer held them.", func(h store.HistoryStats) int64 { return h.Alone })
}

// Settle waits until the background work on commit walks that earlier requests started has ended.
func (s *Server) Settle() { s.objects.WaitKept() }
