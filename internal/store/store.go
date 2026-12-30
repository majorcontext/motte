// Package store keeps the git objects of a repository in packs and the
// operation objects of a workspace, in one object store. HTTP, grants and the
// SQL index are in other packages.
package store

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"go.opentelemetry.io/otel/trace"
	"io"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
	"weak"

	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
	"golang.org/x/sync/singleflight"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/gitproto"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/npack"
	"go.majorcontext.com/motte/internal/treeindex"
	"go.majorcontext.com/motte/meta"
)

var (
	ErrNotFound = errors.New("store: object not found")
	ErrInvalid  = errors.New("store: invalid object name or content")
	ErrTooLarge = errors.New("store: object too large")
	// ErrLacksParent is a pack with a commit whose parent, or with a tag whose target, the repository lacks.
	ErrLacksParent = errors.New("store: the repository lacks a parent of the pack")
	// ErrDuplicateName is a tree that names an entry twice. It is also an ErrInvalid.
	ErrDuplicateName = fmt.Errorf("%w: a tree names an entry twice", ErrInvalid)
	// ErrDeltaDepth is an imported pack with a delta chain of more than gitpack.MaxImportDepth deltas. It is also an
	// ErrInvalid.
	ErrDeltaDepth = fmt.Errorf("%w: a delta chain of the pack is too long", ErrInvalid)
	// ErrBulkStop is the answer of the grow function of TreeBulk that ends the read early, with the trees that it has. For
	// the first tree, TreeBulk reads on as if grow had answered nil. Any other error of grow ends the read with that error.
	ErrBulkStop = errors.New("store: end the bulk read")
	// ErrBusy is the failure of a write that gave up on the manifest of its repository: too many writes wait for it, or
	// it changed too fast. The write can run again.
	ErrBusy = errors.New("store: busy")
)

const (
	MaxOpBytes   = 8 << 20
	MaxPackBytes = 64 << 20
	MaxIdxBytes  = 8 << 20
	// MaxBlobBatchBytes bounds the blobs that one batch read returns.
	MaxBlobBatchBytes = 16 << 20
	// MaxBatch bounds the objects of one put.
	MaxBatch     = 100000
	maxTreeBytes = gitpack.MaxObjectBytes
	maxOpenBytes = 256 << 20
	// maxIndexBytes is the memory of the layer cache: blocks of records, graphs, sizes and the handles that are larger
	// than maxHandleBytes.
	maxIndexBytes = 96 << 20
	// maxStreamBlockBytes is the memory of the stream block cache: the blocks that blob streams read, apart from the
	// layer cache. At 0, the streams keep their blocks in the layer cache: a fixed bound below what a burst of
	// concurrent streams reads makes each stream read its evicted blocks again.
	maxStreamBlockBytes = 0
	// maxHandleBytes is the memory of the handle cache: layer directories, index layers and native layers. Apart from
	// maxIndexBytes, because a request that reads many blocks once would otherwise evict the handles that every lookup
	// needs.
	maxHandleBytes = 32 << 20
	// MemoryBudget is the bytes that requests may hold while they work, apart from the bodies that are still being read.
	MemoryBudget = 512 << 20
	// inlineBudget is the bytes that the tail merges of writes may hold, apart from MemoryBudget. A write that runs
	// while requests hold the whole of MemoryBudget still merges its tail.
	inlineBudget = 64 << 20
	// LandBudget is the bytes that the leaders of lands may hold, apart from MemoryBudget. A leader that waits behind
	// fetches holds up every land of its ref.
	LandBudget   = 128 << 20
	blockTimeout = 30 * time.Second
	// inFlightBytes bounds the bytes that the prefetches of one request have in flight. ReadAheadBytes adds what they
	// keep, the most that the read-ahead of a request holds.
	inFlightBytes  = 2 << 20
	ReadAheadBytes = inFlightBytes + aheadKeep
	// maxObjectCacheBytes is the memory of the cache of commits and trees.
	maxObjectCacheBytes = 64 << 20
	// maxCachedObject is the largest commit or tree that the cache keeps.
	maxCachedObject = 64 << 10
	// maxOpCacheBytes is the memory of the cache of op log objects. A restore reads every operation and view of a
	// workspace, each a bucket read, and the next restore of that workspace reads most of them again.
	maxOpCacheBytes = 22 << 20
	// opAnswers is the answers that stream a cached op log object at once. Each holds at most maxCachedOp, which the
	// cache can drop while the answer runs, and a write buffer of 256 KiB, so the slots and the cache share the 32 MiB
	// term of the op log cache.
	opAnswers = 8
	// maxCachedOp is the largest op log object that the cache keeps, so that one large view does not empty it.
	maxCachedOp = 1 << 20
	// readWorkers bounds the concurrent bucket reads of one prefetch or one batched lookup.
	readWorkers = 16
	// blobWorkers bounds the concurrent bucket reads of one prefetch window of a blob batch or stream, whose blobs lie
	// far apart in the packs.
	blobWorkers = 32
	// treeAhead is the trees of a bulk tree read that one prefetch reads in advance.
	treeAhead = 256
	blobAhead = 256
	// sizeBatch is the blobs whose headers a bulk tree read prefetches together, and sizeWorkers the concurrent reads
	// of that prefetch. The headers of a batch must fit the read-ahead buffer of the request, aheadKeep, so the batch
	// stays well under it.
	sizeBatch        = 512
	sizeGroups       = 16
	sizeWorkers      = 64
	treeWindows      = 8
	treeFills        = 8
	defaultFillBlobs = 16384
)

// Repo names a repository as <prefix>:<path>.
type Repo struct{ Prefix, Path string }

func (r Repo) String() string { return r.Prefix + ":" + r.Path }

// ParseRepo reads the text form. It rejects a prefix or a path that the
// object keys cannot carry.
func ParseRepo(s string) (Repo, error) {
	prefix, path, ok := strings.Cut(s, ":")
	if !ok || !forgeID.MatchString(prefix) || path == "" || len(path) > 512 || !utf8.ValidString(path) {
		return Repo{}, ErrInvalid
	}
	return Repo{Prefix: prefix, Path: path}, nil
}

// PackIndex is the metadata that the store keeps about the packs of a repo: the manifest of layers and the retired files.
type PackIndex interface {
	RetireFiles(ctx context.Context, repo string, keys []string, at time.Time) error
	RetiredFiles(ctx context.Context, repo string, retiredBefore, staleBefore time.Time, limit int) ([]meta.Retired, error)
	ForgetRetired(ctx context.Context, repo string, keys []string) error
	BeginDelete(ctx context.Context, repo string, keys []string, now, staleBefore, retiredBefore time.Time) ([]string, error)
	Manifest(ctx context.Context, repo string) (meta.Manifest, error)
	SwapManifest(ctx context.Context, repo string, expect int64, body []byte) (int64, error)
	DropLayerChunks(ctx context.Context, repo string, before, at time.Time, limit int) (int, error)
}

type OpKind string

const (
	OpOperation OpKind = "operations"
	OpView      OpKind = "views"
)

var (
	opID    = regexp.MustCompile(`^[0-9a-f]{16,128}$`)
	packID  = regexp.MustCompile(`^[0-9a-f]{64}$`)
	forgeID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)
	wsID    = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
)

// Service stores the objects of every repo and workspace in one object store.
type Service struct {
	st         bucket.Store
	index      PackIndex
	small      smallstore.Store
	clk        clock.Clock
	grace      time.Duration
	sched      schedState
	mergePacks int
	logger     *slog.Logger
	names      gitpack.Names
	maxBases   int64

	budget *semaphore.Weighted
	hist   *historyBuilds
	inline *semaphore.Weighted
	landed *semaphore.Weighted

	icache *clockCache
	hcache *clockCache
	scache *clockCache
	ocache *clockCache
	nst    nativeCounters
	// opcache keeps op log objects by bucket key. An object never changes under its key: PutOp creates it once.
	opcache *clockCache
	drains  sync.Map
	hintMu  sync.Mutex
	hints   map[string]context.CancelFunc
	waiting map[string]int
	gap     func()
	opSlots *semaphore.Weighted
	// heldCheck is the most objects of a put that allHeld looks up first.
	heldCheck int
	// fillBlobs is the blobs that a bulk tree read gathers before it starts a fill of their sizes.
	fillBlobs  int
	rcache     *rangeCache
	npages     *npack.PageCache
	nload      *semaphore.Weighted
	nloadMax   int64
	nwrites    func(Repo) bool
	nedit      func([]byte)
	ndamaged   sync.Map
	ncap       int
	warmChunk  int
	warmMax    int64
	warmSpan   int
	runGap     int
	wcache     *clockCache
	keeping    *semaphore.Weighted
	keepers    sync.WaitGroup
	pruned     map[string]pruneResume
	pruneGen   map[string]uint64
	pruning    map[string]bool
	pruneNext  map[string]time.Time
	wmu        sync.Mutex
	wgen       uint64
	preMu      sync.Mutex
	prePending map[string]walkJob
	preOrder   []string
	preRunning int
	preBusy    map[string]bool
	preClosed  bool
	preSeen    map[string]int64
	preKept    map[string]int
	treeBuilds singleflight.Group
	treeBuild  *semaphore.Weighted
	// tailMin and tailPacks are the trigger and the pack cap of the tail compaction, and maxTreeBytes the bound of the
	// tree objects of an index; the tests of their limits lower them.
	tailMin, tailPacks int
	maxTreeBytes       int64
	preCtx             context.Context
	kept               func(ctx context.Context, repo Repo, ref string, gen int64, tip gitpack.SHA)
	preStop            context.CancelFunc
	runMu              sync.Mutex
	runs               map[runKey]*blockRun
	// rflight bounds the bytes of the bucket reads that outlive the requests that began them.
	rflight         *semaphore.Weighted
	bulkReads       *semaphore.Weighted
	bulkReadMax     int64
	readBudget      int64
	loads           singleflight.Group
	loadCtx         context.Context
	loadStop        context.CancelFunc
	loadMu          sync.Mutex
	loadsStopped    bool
	loadRuns        sync.WaitGroup
	maint           sync.Map
	manifestQueues  sync.Map
	mcache          *manifestCache
	manifestDecodes atomic.Int64
	tailAgain       sync.Map
	stats           maintStats

	mu        sync.Mutex
	open      map[string]*openPack
	order     []string
	openBytes int
	metaBytes int
	evicted   int

	hits, misses, idxBytes, rangeReads, rangeBytes atomic.Int64
	ihits, imisses                                 atomic.Int64
	hhits, hloads, hspills                         atomic.Int64

	slowAfter time.Duration
	// tracer records the slow read spans of this service; nil takes the global tracer.
	tracer trace.Tracer
	// graphCap is the most commits that the graph of an imported pack holds.
	graphCap int
	slowAt   atomic.Int64

	convert bool
	// convertHigh and convertLow are the native layers that start a conversion and that it leaves native.
	convertHigh, convertLow int
	convertPart             int64
	// converting keeps the state of a conversion between passes, so a repository goes on from convertHigh down to
	// convertLow and does not convert on each write at the high mark. nself maps a repository prefix to the native
	// files whose recipes need no other file, so a step does not read the index of each newer layer again.
	converting, nself sync.Map
}

// CacheStats counts the open-pack cache, the layer cache and the bucket reads that fill them.
type CacheStats struct {
	Hits, Misses, Evictions int64
	OpenPacks, OpenBytes    int64
	IndexBytes              int64
	RangeReads, RangeBytes  int64
	IndexHits, IndexMisses  int64
	IndexEvictions          int64
	IndexResident           int64
	HandleHits, HandleLoads int64
	HandleEvictions         int64
	HandleSpills            int64
	HandleResident          int64
	StreamBlockEvictions    int64
	StreamBlockResident     int64
	RangeCacheHits          int64
	RangeCacheMisses        int64
	RangeCacheBytes         int64
	RangeCacheEvictions     int64
}

// CacheStats returns the counters of the open-pack cache.
func (s *Service) CacheStats() CacheStats {
	s.mu.Lock()
	open, bytes, ev := len(s.open), s.openBytes, s.evicted
	s.mu.Unlock()
	resident, iev := s.icache.stats()
	hres, hev := s.hcache.stats()
	sres, sev := s.scache.stats()
	rhits, rmisses, rused, revicted := s.rcache.stats()
	return CacheStats{
		Hits: s.hits.Load(), Misses: s.misses.Load(), Evictions: int64(ev), OpenPacks: int64(open), OpenBytes: int64(bytes),
		IndexBytes: s.idxBytes.Load(), RangeReads: s.rangeReads.Load(), RangeBytes: s.rangeBytes.Load(),
		IndexHits: s.ihits.Load(), IndexMisses: s.imisses.Load(), IndexEvictions: int64(iev), IndexResident: int64(resident),
		HandleHits: s.hhits.Load(), HandleLoads: s.hloads.Load(), HandleEvictions: int64(hev), HandleSpills: s.hspills.Load(),
		HandleResident: int64(hres), StreamBlockEvictions: int64(sev), StreamBlockResident: int64(sres),
		RangeCacheHits: rhits, RangeCacheMisses: rmisses, RangeCacheBytes: rused, RangeCacheEvictions: revicted,
	}
}

// Reserve takes bytes of MemoryBudget, at most the whole budget, and waits while the budget is spent. The caller
// releases it.
func (s *Service) Reserve(ctx context.Context, bytes int64) (release func(), err error) {
	n := min(bytes, MemoryBudget)
	if err := s.budget.Acquire(ctx, n); err != nil {
		return nil, err
	}
	return func() { s.budget.Release(n) }, nil
}

func (s *Service) TryReserve(bytes int64) (release func(), ok bool) {
	n := min(bytes, MemoryBudget)
	if !s.budget.TryAcquire(n) {
		return nil, false
	}
	return func() { s.budget.Release(n) }, true
}

// ReserveLand takes bytes of LandBudget, at most the whole budget, and waits while the budget is spent. The caller
// releases it.
func (s *Service) ReserveLand(ctx context.Context, bytes int64) (release func(), err error) {
	n := min(bytes, LandBudget)
	if err := s.landed.Acquire(ctx, n); err != nil {
		return nil, err
	}
	return func() { s.landed.Release(n) }, nil
}

// Option tunes a Service.
type Option func(*Service)

// WithClock sets the clock that stamps retired files. It defaults to the real clock.
func WithClock(c clock.Clock) Option { return func(s *Service) { s.clk = c } }

// WithKept sets work that the precompute worker runs after it kept the tree index of a move, and only then, with the
// context that Close cancels, so the work shares the bound on running workers and ends with the service.
func WithKept(f func(ctx context.Context, repo Repo, ref string, gen int64, tip gitpack.SHA)) Option {
	return func(s *Service) { s.kept = f }
}

func WithNativeWrites(f func(Repo) bool) Option { return func(s *Service) { s.nwrites = f } }

func WithNativeConvert(on bool) Option { return func(s *Service) { s.convert = on } }

// WithLogger sets the logger of the warnings of maintenance. It defaults to the default logger.
func WithLogger(l *slog.Logger) Option {
	return func(s *Service) {
		if l != nil {
			s.logger = l
		}
	}
}

// WithGrace sets how long a retired file stays before Maintain deletes it. A request that began within the grace
// reads a consistent set. A value of zero or less keeps DefaultGrace.
func WithGrace(d time.Duration) Option {
	return func(s *Service) {
		if d > 0 {
			s.grace = d
		}
	}
}

const (
	// DefaultReadBudget is the bytes that the shared bucket reads of all requests may hold at once.
	DefaultReadBudget = 48 << 20
	// MinReadBudget is the least budget: a range that a prefetch plans is at most 1 MiB, and a read reserves three times
	// its length.
	MinReadBudget = 4 << 20
)

// setReadBudget sets the read budget and the part of it that the reads of bulk requests may hold together.
func (s *Service) setReadBudget(n int64) {
	s.rflight, s.readBudget = semaphore.NewWeighted(n), n
	s.bulkReads, s.bulkReadMax = semaphore.NewWeighted(n*2/3), n*2/3
}

// WithReadBudget sets the bytes that the shared bucket reads of all requests may hold at once, at least MinReadBudget.
// It defaults to DefaultReadBudget.
func WithReadBudget(bytes int64) Option {
	return func(s *Service) {
		n := max(bytes, MinReadBudget)
		s.setReadBudget(n)
	}
}

// WithTracerProvider makes the service record its slow read spans and the spans of a drain with tp, not with the global
// tracer provider.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(s *Service) { s.tracer = tp.Tracer("go.majorcontext.com/motte/internal/store") }
}

// WithRangeCache sets the memory of the cache of pack ranges that requests share. A value of zero or less turns the
// cache off. It defaults to DefaultRangeCacheBytes.
func WithRangeCache(bytes int64) Option { return func(s *Service) { s.rcache = newRangeCache(bytes) } }

// tryReserveInline takes bytes of inlineBudget and returns nil at once when it lacks them.
func (s *Service) tryReserveInline(bytes int64) (release func()) {
	n := min(bytes, inlineBudget)
	if !s.inline.TryAcquire(n) {
		return nil
	}
	return func() { s.inline.Release(n) }
}

func New(st bucket.Store, index PackIndex, opts ...Option) *Service {
	preCtx, preStop := context.WithCancel(context.Background())
	loadCtx, loadStop := context.WithCancel(context.Background())
	s := &Service{preCtx: preCtx, preStop: preStop, loadCtx: loadCtx, loadStop: loadStop, st: st, index: index, mcache: newManifestCache(maxManifestCacheBytes), clk: clock.Real(), logger: slog.Default(), names: gitpack.NewDetector, maxBases: maxPushBases, grace: DefaultGrace, mergePacks: tailMaxPacks, open: map[string]*openPack{}, runs: map[runKey]*blockRun{}, budget: semaphore.NewWeighted(MemoryBudget), hist: newHistoryBuilds(DefaultHistoryLimits), inline: semaphore.NewWeighted(inlineBudget), landed: semaphore.NewWeighted(LandBudget), icache: newClockCache(maxIndexBytes), hcache: newClockCache(maxHandleBytes), scache: newClockCache(maxStreamBlockBytes), ocache: newClockCache(maxObjectCacheBytes), wcache: newClockCache(walkCacheBytes), keeping: semaphore.NewWeighted(walkKeepers), prePending: map[string]walkJob{}, preBusy: map[string]bool{}, preSeen: map[string]int64{}, preKept: map[string]int{}, treeBuild: semaphore.NewWeighted(treeBuilders), tailMin: tailMinPacks, tailPacks: tailMaxPacks, maxTreeBytes: treeindex.MaxTreeBytes, opcache: newClockCache(maxOpCacheBytes), heldCheck: heldCheckMax, fillBlobs: defaultFillBlobs, rcache: newRangeCache(DefaultRangeCacheBytes), npages: npack.NewPageCache(nativePageBytes), nload: semaphore.NewWeighted(nativeLoadBytes), nloadMax: nativeLoadBytes, ncap: maxNativeLayers, convertHigh: convertHigh, convertLow: convertLow, convertPart: convertPartBytes, warmChunk: defaultWarmChunk, warmMax: warmLayerBytes, warmSpan: warmSpanBlocks, runGap: runGapBlocks, slowAfter: slowReadAfter, graphCap: midx.MaxGraphCommits, opSlots: semaphore.NewWeighted(opAnswers)}
	s.setReadBudget(DefaultReadBudget)
	for _, o := range opts {
		o(s)
	}
	return s
}

func mapNotFound(err error) error {
	if errors.Is(err, bucket.ErrNotFound) {
		return ErrNotFound
	}
	return err
}

// ValidWorkspaceID reports whether id can name a workspace.
func ValidWorkspaceID(id string) bool { return wsID.MatchString(id) }

func opKey(ws string, kind OpKind, id string) (string, error) {
	if !wsID.MatchString(ws) || (kind != OpOperation && kind != OpView) || !opID.MatchString(id) {
		return "", ErrInvalid
	}
	return "ops/" + ws + "/" + string(kind) + "/" + id, nil
}

func repoPrefix(r Repo) (string, error) {
	if !forgeID.MatchString(r.Prefix) || r.Path == "" {
		return "", ErrInvalid
	}
	return "repos/" + r.Prefix + "/" + base64.RawURLEncoding.EncodeToString([]byte(r.Path)), nil
}

func (s *Service) PutOp(ctx context.Context, ws string, kind OpKind, id string, data []byte) error {
	return s.PutOpLive(ctx, ws, kind, id, data, nil)
}

// CachedOp returns an op log object from the memory cache, without a read of the bucket, and a release of its answer
// slot that the caller calls when its answer ends. A nil release means that the cache lacks the object. The call waits
// for a free slot only when the cache holds the object, and takes the object after it took the slot, so a waiting call
// holds no object that the cache may drop.
func (s *Service) CachedOp(ctx context.Context, ws string, kind OpKind, id string) ([]byte, func(), error) {
	key, err := opKey(ws, kind, id)
	if err != nil {
		return nil, nil, nil
	}
	if _, ok := s.opcache.get(key); !ok {
		return nil, nil, nil
	}
	if err := s.opSlots.Acquire(ctx, 1); err != nil {
		return nil, nil, err
	}
	v, ok := s.opcache.get(key)
	if !ok {
		s.opSlots.Release(1)
		return nil, nil, nil
	}
	return v.([]byte), func() { s.opSlots.Release(1) }, nil
}

func (s *Service) GetOp(ctx context.Context, ws string, kind OpKind, id string) ([]byte, error) {
	key, err := opKey(ws, kind, id)
	if err != nil {
		return nil, err
	}
	if v, ok := s.opcache.get(key); ok {
		return v.([]byte), nil
	}
	data, err := s.st.Get(ctx, key)
	if err != nil {
		return nil, mapNotFound(err)
	}
	if len(data) <= maxCachedOp {
		// A bucket read can return a slice with spare capacity, which the cache would keep whole.
		kept := bytes.Clone(data)
		s.opcache.put(key, kept, cap(kept)+len(key)+rangeEntryBytes)
	}
	return data, nil
}

// heldCheckMax is the most objects of a put that the service first looks up, unless heldCheck of the service is set. A small put is often of objects that the
// repo holds, such as the conflict tree that a jj workspace stores again at each start, and a pack write costs a
// bucket round trip; a large put is of new objects, and the lookups would cost more than they save.
const heldCheckMax = 64

// allHeld reports whether the packs of the repo hold every one of names, so that the put writes no pack. A
// body that a small commit holds does not count: the caller may publish a ref at the put, and a ref needs packs. A failed
// lookup answers false, and the put writes the pack.
func (s *Service) allHeld(ctx context.Context, repo Repo, names []gitpack.SHA) bool {
	if len(names) > s.heldCheck {
		return false
	}
	start := time.Now()
	held, err := s.hasPacked(ctx, repo, names)
	all := err == nil && !slices.Contains(held, false)
	statsFrom(ctx).heldCheck(len(names), time.Since(start), all)
	return all
}

// CheckObject is the content check that every route that stores an object makes: a known type, the size limit and, for a
// tree, distinct entry names.
func CheckObject(o gitpack.Object) error {
	if o.Type < gitpack.Commit || o.Type > gitpack.Tag {
		return ErrInvalid
	}
	if len(o.Data) > gitpack.MaxObjectBytes {
		return ErrTooLarge
	}
	return refuseDuplicateNames(o.Type, o.Data)
}

// Name returns the name of o, whose bytes come from outside. Bytes with the mark of a SHA-1 collision attack are a
// *gitpack.CollisionError, which is also an ErrInvalid.
func (s *Service) Name(ctx context.Context, repo Repo, o gitpack.Object) (gitpack.SHA, error) {
	name, err := s.names.Of(o.Type, o.Data)
	return name, s.refused(ctx, repo, err)
}

// refused makes a *gitpack.CollisionError an ErrInvalid too and logs it with the repo. Any other error stays as it is.
func (s *Service) refused(ctx context.Context, repo Repo, err error) error {
	var attack *gitpack.CollisionError
	if !errors.As(err, &attack) {
		return err
	}
	s.logger.WarnContext(ctx, "object refused: SHA-1 collision attack", "repo", repo.String(), "object", attack.Name.String())
	return fmt.Errorf("%w: %w", ErrInvalid, attack)
}

// PutObjects stores objects as one pack and returns their names in order.
func (s *Service) PutObjects(ctx context.Context, repo Repo, objs []gitpack.Object) ([]gitpack.SHA, error) {
	if len(objs) == 0 || len(objs) > MaxBatch {
		return nil, ErrInvalid
	}
	size := 0
	names := make([]gitpack.SHA, len(objs))
	for i, o := range objs {
		if err := CheckObject(o); err != nil {
			return nil, err
		}
		name, err := s.Name(ctx, repo, o)
		if err != nil {
			return nil, err
		}
		names[i] = name
		size += len(o.Data)
	}
	if size > MaxPackBytes {
		return nil, ErrTooLarge
	}
	if s.allHeld(ctx, repo, names) {
		return names, nil
	}
	return s.storeObjects(ctx, repo, objs, false)
}

// storeObjects stores objs as one pack. With graph it also stores the graph records of their commits.
func (s *Service) storeObjects(ctx context.Context, repo Repo, objs []gitpack.Object, graph bool) ([]gitpack.SHA, error) {
	names, ok, err := s.putNativeObjects(ctx, repo, objs)
	if err != nil {
		return nil, err
	}
	if !ok {
		pack, idx, built := gitpack.Build(objs)
		sum := sha256.Sum256(pack)
		var commits []midx.Commit
		if graph {
			commits = s.graphOf(ctx, repo, objs, built)
		}
		if err := s.putPack(ctx, repo, hex.EncodeToString(sum[:]), idx, pack, commits, objectSizes(objs, built)); err != nil {
			return nil, err
		}
		names = built
	}
	s.keepObjects(repo, objs, names)
	return names, nil
}

// ImportPack stores a pack and its v2 index under the SHA-256 of the pack.
func (s *Service) ImportPack(ctx context.Context, repo Repo, id string, idx, pack []byte) error {
	return s.importPack(ctx, repo, id, idx, pack, nil)
}

// ImportWhole is ImportPack for a pack of gitproto.Copy, which leaves out what the parents of its commits reach. It
// stores nothing and returns ErrLacksParent when the repository does not hold a parent. So a commit that came only by
// this call is there with all that it reaches.
func (s *Service) ImportWhole(ctx context.Context, repo Repo, id string, idx, pack []byte) error {
	return s.importPack(ctx, repo, id, idx, pack, &packParents{names: map[gitpack.SHA]bool{}})
}

// maxPackParents bounds the parents outside of a pack that ImportWhole looks up.
const maxPackParents = 1 << 16

// packParents are the parents of commits and the targets of tags that a pack names and does not hold.
type packParents struct{ names map[gitpack.SHA]bool }

func (e *packParents) add(p *gitpack.Pack, t gitpack.Type, data []byte) error {
	var parents []gitpack.SHA
	ok := true
	switch t {
	case gitpack.Commit:
		parents, ok = CommitParents(data)
	case gitpack.Tag:
		parents = make([]gitpack.SHA, 1)
		parents[0], ok = gitproto.TagTarget(data)
	}
	if !ok {
		return ErrInvalid
	}
	for _, name := range parents {
		if !p.Has(name) {
			e.names[name] = true
		}
	}
	if len(e.names) > maxPackParents {
		return ErrTooLarge
	}
	return nil
}

func (s *Service) importPack(ctx context.Context, repo Repo, id string, idx, pack []byte, parents *packParents) error {
	sum := sha256.Sum256(pack)
	if !packID.MatchString(id) || id != hex.EncodeToString(sum[:]) || len(pack) == 0 {
		return ErrInvalid
	}
	if len(pack) > MaxPackBytes || len(idx) > MaxPackBytes {
		return ErrTooLarge
	}
	if len(idx) > MaxIdxBytes {
		return ErrTooLarge
	}
	p, err := gitpack.NewPack(idx, bytesReader(pack))
	if err != nil {
		return ErrInvalid
	}
	g, refused := importGraph{max: s.graphCap}, 0
	if err := p.VerifyEach(ctx, idx, pack, s.names, func(name gitpack.SHA, t gitpack.Type, data []byte) error {
		g.add(name, t, data)
		if parents != nil {
			if err := parents.add(p, t, data); err != nil {
				return err
			}
		}
		if t == gitpack.Tree && refusedName(data) != nil {
			refused++
		}
		return refuseDuplicateNames(t, data)
	}); err != nil {
		if errors.Is(err, gitpack.ErrCorrupt) {
			return ErrInvalid
		}
		if errors.Is(err, gitpack.ErrDepth) {
			return ErrDeltaDepth
		}
		if errors.Is(err, gitpack.ErrTooLarge) {
			return ErrTooLarge
		}
		return s.refused(ctx, repo, err)
	}
	if parents != nil {
		held, err := s.Has(ctx, repo, slices.Collect(maps.Keys(parents.names)))
		if err != nil {
			return err
		}
		if slices.Contains(held, false) {
			return ErrLacksParent
		}
	}
	if refused > 0 {
		s.logger.InfoContext(ctx, "import holds names that a push may not add", "repo", repo.String(), "trees", refused)
	}
	return s.putPack(ctx, repo, id, idx, pack, s.importGraphOf(ctx, repo, &g), packSizes(p))
}

// ReceivePack stores the objects of a pushed pack as one pack of the repo. The pack may be thin: the service
// resolves the base of a ref delta from the repo, so the stored pack holds whole objects. A non-nil held is called
// with the inflated bytes that the unpack holds each time that count grows.
func (s *Service) ReceivePack(ctx context.Context, repo Repo, pack []byte, held func(int64) error) error {
	return s.receivePack(ctx, repo, pack, held, nil)
}

// maxPushBases bounds the bytes that the reads of the stored bases of one push hold, counted each time that a read holds
// others, so every link of a chain of deltas counts. Each time counts pushBaseCost more, for the work that does not depend
// on the size.
const (
	maxPushBases = 16 << 30
	pushBaseCost = 2 << 10
)

func (s *Service) receivePack(ctx context.Context, repo Repo, pack []byte, held func(int64) error, check func(*view, []gitpack.Object) error) error {
	whole := check != nil
	v, err := s.view(ctx, repo)
	if err != nil {
		return err
	}
	var last int64
	track := held
	if held != nil {
		track = func(n int64) error { last = n; return held(n) }
	}
	more := func(size int64) error {
		if held == nil {
			return nil
		}
		return held(last + size)
	}
	var bases int64
	external := func(sha gitpack.SHA) (gitpack.Type, []byte, error) {
		return v.getBounded(ctx, sha, func(size int64) error {
			if bases += size + pushBaseCost; bases > s.maxBases {
				return ErrTooLarge
			}
			return more(size)
		}, true)
	}
	objs, err := gitpack.UnpackHeld(ctx, pack, s.names, external, track)
	switch {
	case errors.Is(err, gitpack.ErrCorrupt), errors.Is(err, ErrNotFound):
		return ErrInvalid
	case errors.Is(err, gitpack.ErrTooLarge):
		return ErrTooLarge
	case err != nil:
		return s.refused(ctx, repo, err)
	case len(objs) == 0:
		return nil
	}
	for _, o := range objs {
		if err := refuseDuplicateNames(o.Type, o.Data); err != nil {
			return err
		}
	}
	if check == nil {
		check = func(v *view, objs []gitpack.Object) error {
			has := func(shas []gitpack.SHA) ([]bool, error) { return newReader(v).Has(ctx, shas) }
			if err := checkCommits(objs, has); err != nil {
				return err
			}
			return checkNames(ctx, objs, has, more, func(sha gitpack.SHA, held func(int64) error) (gitpack.Type, []byte, error) {
				return v.getBounded(ctx, sha, func(size int64) error { return cmp.Or(held(size), more(size)) }, true)
			})
		}
	}
	if err := check(v, objs); err != nil {
		return err
	}
	_, err = s.storeObjects(ctx, repo, objs, whole)
	return err
}

func (s *Service) putPack(ctx context.Context, repo Repo, id string, idx, pack []byte, graph []midx.Commit, sizes []uint32) error {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return err
	}
	zfile := midx.BuildSizes(sizes)
	zkey := sizeKey(zfile)
	wid := writeID()
	packKey, idxKey := uniqueKey(id+".pack", wid), uniqueKey(id+".idx", wid)
	var g errgroup.Group
	if zkey != "" {
		g.Go(func() error { return s.storeSizes(ctx, prefix, zkey, zfile, len(sizes)) })
	}
	g.Go(func() error { _, err := s.st.Create(ctx, prefix+"/"+idxKey, idx); return err })
	g.Go(func() error { _, err := s.st.Create(ctx, prefix+"/"+packKey, pack); return err })
	if err := g.Wait(); err != nil {
		return err
	}
	if err := s.appendPack(ctx, repo, midx.Pack{ID: id, Bytes: int64(len(pack)), Key: packKey, Idx: idxKey}, idx, graph, zkey, zfile, ""); err != nil {
		return err
	}
	return nil
}

type bytesReader []byte

func (b bytesReader) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 || off >= int64(len(b)) {
		return 0, io.EOF
	}
	n := copy(p, b[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
func (b bytesReader) Size() int64 { return int64(len(b)) }

// openPack is a pack kept across requests. A request reads it through
// Bind, so the reads carry the context of the request.
type openPack struct {
	p *gitpack.Pack
	b *packReader
	// charged and cached are guarded by Service.mu. charged is what the pack
	// adds to Service.openBytes while cached is true.
	charged int
	cached  bool
	meta    bool
}

// recharge sets the charge of e to its index plus its cached blocks and
// evicts the oldest packs while the cache is over budget.
func (s *Service) recharge(e *openPack) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !e.cached {
		return
	}
	n := e.p.Bytes() + e.p.CachedBytes() + e.b.cachedBytes()
	s.openBytes += n - e.charged
	if e.meta {
		s.metaBytes += n - e.charged
	}
	e.charged = n
	for len(s.order) > 1 && s.openBytes > maxOpenBytes {
		s.evict()
	}
}

func (s *Service) evict() {
	at := 0
	if s.metaBytes <= maxOpenBytes/4*3 {
		for i, k := range s.order {
			if !s.open[k].meta {
				at = i
				break
			}
		}
	}
	old := s.open[s.order[at]]
	s.openBytes -= old.charged
	if old.meta {
		s.metaBytes -= old.charged
	}
	old.cached = false
	s.evicted++
	delete(s.open, s.order[at])
	s.order = append(s.order[:at], s.order[at+1:]...)
}

func (s *Service) openPack(prefix string, ref midx.Pack, meta bool) *openPack {
	key := prefix + "|" + ref.FileKey()
	s.mu.Lock()
	if e, ok := s.open[key]; ok {
		s.mu.Unlock()
		s.hits.Add(1)
		return e
	}
	s.mu.Unlock()
	s.misses.Add(1)
	br := &packReader{svc: s, st: s.st, key: prefix + "/" + ref.FileKey(), size: ref.Bytes}
	e := &openPack{meta: meta, b: br, p: gitpack.NewAt(reqReader{b: br, ctx: context.Background(), own: -1})}
	br.changed = func() { s.recharge(e) }
	e.p.OnCacheChange(func() { s.recharge(e) })
	s.mu.Lock()
	if dup, ok := s.open[key]; ok {
		s.mu.Unlock()
		return dup
	}
	s.open[key] = e
	s.order = append(s.order, key)
	e.cached = true
	s.mu.Unlock()
	s.recharge(e)
	return e
}

// Warm loads the layers of repos, newest layer first, with at most parallel reads at a time. It stops loading when a
// handle first evicts, from the handle cache or, for a handle larger than its bound, from the layer cache, because a
// layer that it loads then only evicts another. It returns the first error.
func (s *Service) Warm(ctx context.Context, repos []Repo, parallel int) error {
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(parallel)
	evictions := func() int64 { return int64(s.hcache.evictions()) + s.hspills.Load() }
	start := evictions()
	for _, repo := range repos {
		if ctx.Err() != nil || evictions() != start {
			break
		}
		v, err := s.view(ctx, repo)
		if err != nil {
			_ = g.Wait()
			return err
		}
		for i := len(v.layers) - 1; i >= 0 && ctx.Err() == nil && evictions() == start; i-- {
			e := v.layers[i]
			g.Go(func() error { _, err := s.layer(ctx, v.prefix, e); return err })
		}
	}
	return g.Wait()
}

// view is the layers of one repo as of one request.
type view struct {
	s      *Service
	prefix string
	layers []midx.Entry
	// handles holds weak pointers to the layers that the request has probed, so a probe takes no lock after the first.
	handles []atomic.Pointer[weak.Pointer[layerH]]
	// graphs holds weak pointers to the graphs that the request has probed, for the same reason.
	graphs []atomic.Pointer[weak.Pointer[midx.Graph]]
	// noGraph holds the keys of the graphs that this request found missing or corrupt, so a walk does not load one again
	// for each commit.
	noGraph sync.Map
	// ahead holds what the prefetches of the request read.
	ahead *aheadBuf
	// window is the size of the aligned ranges that the reads of the request make; zero reads what each object needs.
	window int64
	// walk is set for a commit walk only, which reads commits from the locations of native graphs.
	walk *walkLocs
	// before is a time before the view read the manifest, and after a time after it. A write that ended before
	// before is in the view, and a view of a later before holds what this view read.
	before, after time.Time
	repo          Repo
	gen, pending  int64
}

// baseErr holds the failed read of a delta base of one read, which the pack reports as a missing name. Each read has
// its own, so reads that run at the same time do not report the error of another.
type baseErr struct{ err atomic.Pointer[error] }

// missing is the error for a name that a pack lacks: the failed read of a delta base when there was one.
func (b *baseErr) missing() error {
	if b != nil {
		if e := b.err.Load(); e != nil {
			return *e
		}
	}
	return ErrNotFound
}

func (s *Service) view(ctx context.Context, repo Repo) (*view, error) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return nil, err
	}
	before := time.Now()
	m, row, err := s.loadManifestRow(ctx, repo)
	if err != nil {
		return nil, err
	}
	return &view{repo: repo, gen: row.Generation, pending: row.Pending, s: s, prefix: prefix, layers: m.Layers, handles: make([]atomic.Pointer[weak.Pointer[layerH]], len(m.Layers)), graphs: make([]atomic.Pointer[weak.Pointer[midx.Graph]], len(m.Layers)), ahead: &aheadBuf{}, before: before, after: time.Now()}, nil
}

// locate returns the object sha of the newest layer that holds it. A layer costs at most one block read.
func (v *view) locate(ctx context.Context, sha gitpack.SHA) (object, error) {
	return v.locateFrom(ctx, sha, v.walk != nil)
}

// locateFrom with rows may skip a layer that proves it holds no commit of the name; a name that no layer then
// resolves is looked up again without rows, because a skip says nothing of an object of another type.
func (v *view) locateFrom(ctx context.Context, sha gitpack.SHA, rows bool) (object, error) {
	st := statsFrom(ctx)
	skipped := false
	next := len(v.layers)
	for i := len(v.layers) - 1; i >= 0; i-- {
		st.layer()
		deepProbe(ctx, len(v.layers)-1-i)
		next = v.loadAhead(ctx, i, next)
		h, err := v.handle(ctx, i)
		if err != nil {
			return nil, err
		}
		if rows && v.rowsAt(i, sha) {
			e, how, err := v.located(ctx, i, h, sha)
			if err != nil {
				return nil, err
			}
			switch how {
			case lookLocated:
				return &nativeObject{ctx: ctx, at: layerAt{v, i, h}, p: h.nl.p, e: e}, nil
			case lookAbsent:
				skipped = true
				continue
			}
		}
		o, ok, err := h.rd.find(ctx, layerAt{v, i, h}, sha)
		if err != nil {
			return nil, err
		}
		if ok {
			return o, nil
		}
	}
	if skipped {
		return v.locateFrom(ctx, sha, false)
	}
	return v.locateInline(ctx, sha)
}

// handlesAhead is the number of layers, from the one that a lookup probes on, whose handles it loads at once.
const handlesAhead = 8

// loadAhead starts the loads of the handles of layers i down to i-handlesAhead+1 that no cache holds, from next down,
// so a lookup on a cold service waits for its layers together and not one after another. It returns the next layer to
// start. A load goes on when the lookup finds its object before that layer, as a shared load does.
func (v *view) loadAhead(ctx context.Context, i, next int) int {
	for next > max(0, i-handlesAhead+1) {
		next--
		if j := next; j < i && !v.s.handleKept(v.prefix+"/"+v.layers[j].Key) {
			go func() { _, _ = v.handle(ctx, j) }()
		}
	}
	return next
}

// size is the inflated size of sha, from the pack header.
func (v *view) size(ctx context.Context, sha gitpack.SHA) (int64, error) {
	o, err := v.locate(ctx, sha)
	if err != nil {
		return 0, err
	}
	return o.size()
}

func (v *view) get(ctx context.Context, sha gitpack.SHA) (gitpack.Type, []byte, error) {
	return v.getSized(ctx, sha, nil)
}

// getSized is get that tells before the size of the object, from the pack header, so a caller can reserve memory
// before the object is inflated.
func (v *view) getSized(ctx context.Context, sha gitpack.SHA, before func(size int64) error) (gitpack.Type, []byte, error) {
	return v.getBounded(ctx, sha, before, false)
}

// getBounded is getSized that, with lazy set, calls before with the bytes that the read holds at that moment before
// each allocation of a delta rebuild, in place of one call with the largest object for a delta. A call can be lower
// than an earlier one; a caller that adds up its calls must not set lazy.
func (v *view) getBounded(ctx context.Context, sha gitpack.SHA, before func(size int64) error, lazy bool) (gitpack.Type, []byte, error) {
	pr := v.prepare(ctx, sha, before != nil, lazy)
	if pr.err != nil {
		return 0, nil, pr.err
	}
	if before != nil {
		if err := before(pr.size); err != nil {
			return 0, nil, err
		}
	}
	if !lazy {
		before = nil
	}
	return v.inflate(ctx, pr, before)
}

type prepared struct {
	sha    gitpack.SHA
	size   int64
	cached bool
	t      gitpack.Type
	data   []byte
	obj    object
	err    error
}

func (v *view) prepare(ctx context.Context, sha gitpack.SHA, sized, lazy bool) *prepared {
	pr := &prepared{sha: sha}
	if t, d, ok := v.s.cached(v.prefix, sha, v.before); ok {
		pr.cached, pr.t, pr.data, pr.size = true, t, d, int64(len(d))
		return pr
	}
	start := v.s.clk.Now()
	pr.obj, pr.err = v.locate(ctx, sha)
	statsFrom(ctx).probe(v.s.clk.Since(start))
	if pr.err == nil && sized {
		pr.size, pr.err = pr.obj.footprint(lazy)
	}
	return pr
}

func (v *view) inflate(ctx context.Context, pr *prepared, charge func(int64) error) (gitpack.Type, []byte, error) {
	if pr.cached {
		return pr.t, pr.data, nil
	}
	t, d, err := pr.obj.get(statsFrom(ctx), charge)
	if err == nil {
		v.s.keepObject(v.prefix, pr.sha, t, d, v.after)
	}
	return t, d, err
}

type objKey struct {
	prefix string
	sha    gitpack.SHA
}

type cachedObject struct {
	t    gitpack.Type
	data []byte
	at   time.Time
}

// cached returns a commit or tree that an earlier read or write kept, when a view that read its manifest at before
// holds it: the cache keeps the time after which every such view does. The caller never changes the data.
func (s *Service) cached(prefix string, sha gitpack.SHA, before time.Time) (gitpack.Type, []byte, bool) {
	o, ok := s.ocache.get(objKey{prefix, sha})
	if !ok {
		return 0, nil, false
	}
	c := o.(cachedObject)
	if c.at.After(before) {
		return 0, nil, false
	}
	return c.t, c.data, true
}

func (s *Service) keepObject(prefix string, sha gitpack.SHA, t gitpack.Type, data []byte, at time.Time) {
	if (t == gitpack.Commit || t == gitpack.Tree) && len(data) <= maxCachedObject {
		s.ocache.put(objKey{prefix, sha}, cachedObject{t, data, at}, len(data)+96)
	}
}

func (s *Service) keepObjects(repo Repo, objs []gitpack.Object, names []gitpack.SHA) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return
	}
	at := time.Now()
	for i, o := range objs {
		s.keepObject(prefix, names[i], o.Type, o.Data, at)
	}
}

func (s *Service) Get(ctx context.Context, repo Repo, sha gitpack.SHA) (gitpack.Type, []byte, error) {
	v, err := s.view(ctx, repo)
	if err != nil {
		return 0, nil, err
	}
	return v.get(ctx, sha)
}

// Reader reads the objects of one repo against the pack list of the moment that Reader was called, so a request
// that reads many objects lists the packs once.
type Reader struct {
	v      *view
	flight *semaphore.Weighted
	ranges int
	slot   func(context.Context) (func(), error)
}

// WithRangeSlots returns a reader whose prefetch reads at most ranges ranges at a time and takes a slot from slot
// for each range, which the shared flight of the range takes when it starts and holds until its bucket read ends, also when the request has left. A range that gets no slot is
// left to the Get that needs it.
func (r *Reader) WithRangeSlots(ranges int, slot func(context.Context) (func(), error)) *Reader {
	c := *r
	c.ranges, c.slot = max(ranges, 1), slot
	return &c
}

// WithReadWindow makes the reads of the request read aligned ranges of w bytes, so the objects that lie near one
// another cost one read. It sets the window of the view of the reader, which belongs to one request.
func (r *Reader) WithReadWindow(w int64) *Reader {
	r.v.window = w
	return r
}

func (r *Reader) inRange(ctx context.Context) context.Context {
	if r.slot == nil {
		return ctx
	}
	return withLoadSlot(ctx, r.slot)
}

func newReader(v *view) *Reader {
	return &Reader{v: v, flight: semaphore.NewWeighted(inFlightBytes)}
}

func (s *Service) Reader(ctx context.Context, repo Repo) (*Reader, error) {
	v, err := s.view(ctx, repo)
	if err != nil {
		return nil, err
	}
	return newReader(v), nil
}

// Packs is the number of packs that the layers of the reader list.
func (r *Reader) Packs() int {
	n := 0
	for _, l := range r.v.layers {
		n += l.NPacks
	}
	return n
}

func (r *Reader) Get(ctx context.Context, sha gitpack.SHA) (gitpack.Type, []byte, error) {
	return r.v.get(ctx, sha)
}

// GetSized is Get that calls before with the size of the object before it reads the object. An error of before stops
// the read. For an object that a pack stores as a delta the size is the largest object.
func (r *Reader) GetSized(ctx context.Context, sha gitpack.SHA, before func(size int64) error) (gitpack.Type, []byte, error) {
	return r.v.getSized(ctx, sha, before)
}

// GetCharged is GetSized for a caller whose before takes the bytes that the read holds at that moment, not the bytes
// it adds. For a delta it runs before each allocation of the rebuild, and a call can be lower than an earlier one, so
// before keeps the largest value. An error of before stops the read and is returned as it is.
func (r *Reader) GetCharged(ctx context.Context, sha gitpack.SHA, before func(size int64) error) (gitpack.Type, []byte, error) {
	return r.v.getBounded(ctx, sha, before, true)
}

// Prefetch reads the pack bytes that Get of shas will need, in few large ranges that it reads at most readWorkers at
// a time. It skips what it cannot place, and a failed read is left to the Get that needs it.
func (r *Reader) Prefetch(ctx context.Context, shas []gitpack.SHA) {
	r.prefetch(ctx, shas, true, readWorkers)
}

// PrefetchHeaders is Prefetch for a caller that reads only the headers of the objects, as the sizes of the blobs of a
// tree: it keeps the first bytes of each object, not the whole object.
func (r *Reader) PrefetchHeaders(ctx context.Context, shas []gitpack.SHA) {
	r.prefetch(ctx, shas, false, readWorkers)
}

func (r *Reader) prefetch(ctx context.Context, shas []gitpack.SHA, whole bool, workers int) {
	sorted := slices.Clone(shas)
	slices.SortFunc(sorted, func(a, b gitpack.SHA) int { return bytes.Compare(a[:], b[:]) })
	sorted = slices.Compact(sorted)
	sorted = slices.DeleteFunc(sorted, func(sha gitpack.SHA) bool { _, _, ok := r.v.s.cached(r.v.prefix, sha, r.v.before); return ok })
	start := r.v.s.clk.Now()
	found, _, _ := r.v.placeNamed(ctx, sorted, true)
	statsFrom(ctx).probe(r.v.s.clk.Since(start))
	r.fetchFound(ctx, found, whole, workers)
}

// prefetchSlices places shas once, then prefetches them a slice at a time and calls read with the names of each slice
// after its prefetch, so the read-ahead still holds a slice when read takes it. The names go in the order of their
// packs and offsets, and a slice ends at maxCount names or before the bytes that its native runs span would pass the
// budget of one native prefetch: the plan of a native prefetch drops the entries past that budget, gaps included. Last,
// read gets the names that the prefetch skips: those in the cache and those that no layer places.
func (r *Reader) prefetchSlices(ctx context.Context, shas []gitpack.SHA, maxCount int, read func([]gitpack.SHA) error) error {
	sorted := slices.Clone(shas)
	slices.SortFunc(sorted, func(a, b gitpack.SHA) int { return bytes.Compare(a[:], b[:]) })
	sorted = slices.Compact(sorted)
	var rest []gitpack.SHA
	sorted = slices.DeleteFunc(sorted, func(sha gitpack.SHA) bool {
		_, _, ok := r.v.s.cached(r.v.prefix, sha, r.v.before)
		if ok {
			rest = append(rest, sha)
		}
		return ok
	})
	start := r.v.s.clk.Now()
	found, missing, err := r.v.placeNamed(ctx, sorted, true)
	statsFrom(ctx).probe(r.v.s.clk.Since(start))
	if err != nil {
		return err
	}
	rest = append(rest, missing...)
	slices.SortStableFunc(found, func(a, b placed) int {
		return cmp.Or(cmp.Compare(a.pk.ID, b.pk.ID), cmp.Compare(a.pk.Key, b.pk.Key), cmp.Compare(a.at(), b.at()))
	})
	for len(found) > 0 {
		n := nativeSlice(found, maxCount)
		slice := found[:n]
		found = found[n:]
		r.fetchFound(ctx, slice, true, readWorkers)
		names := make([]gitpack.SHA, len(slice))
		for i, p := range slice {
			names[i] = p.sha
		}
		if err := read(names); err != nil {
			return err
		}
	}
	if len(rest) == 0 {
		return nil
	}
	return read(rest)
}

// nativeSlice is the number of names at the head of found, which is in the order of packs and offsets, that one read
// ahead plans whole: at most maxCount, and no more than the bytes that planNative lets the runs of one file span.
func nativeSlice(found []placed, maxCount int) int {
	n, spanned, end := 0, int64(0), int64(0)
	for n < len(found) && n < maxCount {
		if p := found[n]; p.nat {
			from, to := int64(p.ne.Offset), int64(p.ne.Offset+p.ne.Stored)
			cost, joined := to-from, n > 0 && found[n-1].nat && found[n-1].pk == p.pk && from <= end+spanGap
			if joined {
				cost = max(0, to-end)
			}
			if n > 0 && spanned+cost > maxSpanBytes/2 {
				break
			}
			spanned = spanned + cost
			if joined {
				end = max(end, to)
			} else {
				end = to
			}
		}
		n++
	}
	return n
}

func (r *Reader) prefetchKept(ctx context.Context, shas []gitpack.SHA) (kept map[gitpack.SHA]bool, native bool) {
	sorted := slices.Clone(shas)
	slices.SortFunc(sorted, func(a, b gitpack.SHA) int { return bytes.Compare(a[:], b[:]) })
	var found []placed
	start := r.v.s.clk.Now()
	if r.v.walk != nil {
		found, _ = r.v.placeLocated(ctx, sorted)
	} else {
		found, _, _ = r.v.placeNamed(ctx, sorted, true)
	}
	statsFrom(ctx).probe(r.v.s.clk.Since(start))
	r.fetchFound(ctx, found, true, readWorkers)
	kept = make(map[gitpack.SHA]bool, len(found))
	for _, p := range found {
		native = native || p.nat
		if !p.nat || r.v.ahead.coverKey(r.v.prefix+"/"+p.pk.Key, int64(p.ne.Offset), int64(p.ne.Offset+p.ne.Stored)) != nil {
			kept[p.sha] = true
		}
	}
	return kept, native
}

func (r *Reader) fetchFound(ctx context.Context, found []placed, whole bool, workers int) {
	ctx = withCause(ctx, causePrefetch)
	byPack := map[*openPack][]int64{}
	native := map[midx.Pack][]npack.Entry{}
	for _, p := range found {
		switch {
		case !p.nat:
			byPack[p.e] = append(byPack[p.e], p.off)
		case whole:
			native[p.pk] = append(native[p.pk], p.ne)
		}
	}
	var g errgroup.Group
	if r.ranges > 0 {
		workers = r.ranges
	}
	g.SetLimit(workers)
	for pk, es := range native {
		key := r.v.prefix + "/" + pk.Key
		b := &packReader{svc: r.v.s, st: r.v.s.st, key: key, size: pk.Bytes}
		runs, skipped := r.v.ahead.planNative(key, es)
		r.v.s.nst.aheadSkipped.Add(int64(skipped))
		for _, run := range runs {
			if r.flight.Acquire(ctx, run.end-run.start) != nil {
				break
			}
			g.Go(func() error {
				defer r.flight.Release(run.end - run.start)
				d, err := b.read(r.inRange(ctx), run.start, run.end)
				if err == nil && int64(len(d)) == run.end-run.start {
					keepRecords(r.v.ahead, key, run, d)
				}
				return nil
			})
		}
	}
	for e, offs := range byPack {
		for _, run := range e.b.plan(offs, r.v.ahead) {
			if r.flight.Acquire(ctx, run.end-run.start) != nil {
				break
			}
			release := sync.OnceFunc(func() { r.flight.Release(run.end - run.start) })
			g.Go(func() error {
				defer release()
				if e.b.fetchRun(r.inRange(ctx), r.v.ahead, run, whole, release, r.flight) == nil {
					r.v.ahead.read(e.b.key, run.offs)
				}
				return nil
			})
		}
	}
	_ = g.Wait()
}

// Has reports for each sha whether the repo holds it, from the pack indexes only. It asks each layer, newest first,
// for every name that no newer layer holds, so the blocks that a layer reads for them are read together.
func (r *Reader) Has(ctx context.Context, shas []gitpack.SHA) ([]bool, error) {
	pending := slices.Clone(shas)
	slices.SortFunc(pending, func(a, b gitpack.SHA) int { return bytes.Compare(a[:], b[:]) })
	pending = slices.Compact(pending)
	st := statsFrom(ctx)
	for i := len(r.v.layers) - 1; i >= 0 && len(pending) > 0; i-- {
		st.layer()
		h, err := r.v.handle(ctx, i)
		var rest []gitpack.SHA
		if err == nil {
			rest, err = h.rd.absent(ctx, layerAt{r.v, i, h}, pending)
		}
		if errors.Is(err, ErrNotFound) {
			if pending, err = r.unlocated(ctx, pending); err != nil {
				return nil, err
			}
			break
		}
		if err != nil {
			return nil, err
		}
		pending = rest
	}
	pending, err := r.inlineHas(ctx, pending)
	if err != nil {
		return nil, err
	}
	out := make([]bool, len(shas))
	for i, sha := range shas {
		_, absent := slices.BinarySearchFunc(pending, sha, func(a, b gitpack.SHA) int { return bytes.Compare(a[:], b[:]) })
		out[i] = !absent
	}
	return out, nil
}

// unlocated looks each name up alone and returns those that no layer holds, as Has answers when a layer cannot answer
// for all of its names at once.
func (r *Reader) unlocated(ctx context.Context, shas []gitpack.SHA) ([]gitpack.SHA, error) {
	var out []gitpack.SHA
	for _, sha := range shas {
		_, err := r.v.locate(ctx, sha)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return nil, err
		}
		if err != nil {
			out = append(out, sha)
		}
	}
	return out, nil
}

// Blobs returns the blobs of shas. Before it reads a blob, it calls grow, when it is set, with the bytes of the blobs
// read so far and the size that this one holds while it is read, taken from the pack.
func (s *Service) Blobs(ctx context.Context, repo Repo, shas []gitpack.SHA, grow func(size int64) error) ([][]byte, error) {
	out := make([][]byte, 0, len(shas))
	total := 0
	err := s.BlobsEach(ctx, repo, shas, func(n int64) error {
		if grow == nil {
			return nil
		}
		return grow(int64(total) + n)
	}, func(_ gitpack.SHA, d []byte) error {
		if total += len(d); total > MaxBlobBatchBytes {
			return ErrTooLarge
		}
		out = append(out, d)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

type BlobPool struct {
	Workers int
	Bytes   int64
	Cost    func(size int64) int64
	// AfterFirst, when set, runs after fn has seen the first blob and before any read of the others, which then read
	// under the context that it returns. Without it the others are read ahead beside the first blob.
	AfterFirst func(ctx context.Context) (context.Context, error)
}

// BlobsEach calls fn with each blob of shas, in order, as soon as it is read, and never holds the blobs that fn has seen.
// Before it reads a blob, it calls grow, when it is set, with the size that this one holds while it is read. An error of
// fn stops the read. Each blob is a slice of its own, so fn may keep it.
func (s *Service) BlobsEach(ctx context.Context, repo Repo, shas []gitpack.SHA, grow func(size int64) error, fn func(sha gitpack.SHA, data []byte) error) error {
	return s.BlobsEachWith(ctx, repo, shas, grow, BlobPool{}, fn)
}

// BlobsEachWith calls grow and fn from the goroutine of its caller and in the order of shas, as BlobsEach does, so a
// caller needs no lock; the error of a blob inflated ahead is returned only when fn would reach that blob.
func (s *Service) BlobsEachWith(ctx context.Context, repo Repo, shas []gitpack.SHA, grow func(size int64) error, pool BlobPool, fn func(sha gitpack.SHA, data []byte) error) error {
	v, err := s.view(ctx, repo)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(withStream(ctx))
	rd, actx := newReader(v), bucket.WithAhead(ctx, true)
	ahead := func(from int) chan struct{} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			if from < len(shas) {
				rd.prefetch(actx, shas[from:min(from+blobAhead, len(shas))], true, blobWorkers)
			}
		}()
		return done
	}
	first := 0
	cur := make(chan struct{})
	if pool.AfterFirst == nil {
		cur = ahead(1)
	} else {
		close(cur)
	}
	defer func() {
		cancel()
		<-cur
	}()
	if len(shas) > 0 {
		t, d, err := v.getSized(ctx, shas[0], grow)
		if err == nil && t != gitpack.Blob {
			err = ErrInvalid
		}
		if err == nil {
			err = fn(shas[0], d)
		}
		if err != nil {
			return err
		}
		first = 1
	}
	if pool.AfterFirst != nil && len(shas) > 1 {
		if ctx, err = pool.AfterFirst(ctx); err != nil {
			return err
		}
		actx = bucket.WithAhead(ctx, true)
		cur = ahead(1)
	}
	for from := first; from < len(shas); from += blobAhead {
		nxt := ahead(from + blobAhead)
		<-cur
		cur = nxt
		if err := v.eachInOrder(ctx, shas[from:min(from+blobAhead, len(shas))], grow, pool, fn); err != nil {
			return err
		}
	}
	return nil
}

type inflated struct {
	pr         *prepared
	cost       int64
	dispatched bool
	done       chan struct{}
	t          gitpack.Type
	data       []byte
	err        error
}

func (v *view) eachInOrder(ctx context.Context, shas []gitpack.SHA, grow func(size int64) error, pool BlobPool, fn func(sha gitpack.SHA, data []byte) error) error {
	deliver := func(sha gitpack.SHA, t gitpack.Type, d []byte, err error) error {
		if err != nil {
			return err
		}
		if t != gitpack.Blob {
			return ErrInvalid
		}
		return fn(sha, d)
	}
	if pool.Workers < 2 || pool.Cost == nil {
		for _, sha := range shas {
			t, d, err := v.getSized(ctx, sha, grow)
			if err := deliver(sha, t, d, err); err != nil {
				return err
			}
		}
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()
	preps := make(chan *prepared, 4*pool.Workers)
	wg.Go(func() {
		for _, sha := range shas {
			select {
			case preps <- v.prepare(ctx, sha, true, false):
			case <-ctx.Done():
				return
			}
		}
	})
	busy := make(chan struct{}, pool.Workers)
	slots := make([]*inflated, len(shas))
	var used int64
	taken, next := 0, 0
	take := func(wait bool) (bool, error) {
		var pr *prepared
		if wait {
			select {
			case pr = <-preps:
			case <-ctx.Done():
				return false, ctx.Err()
			}
		} else {
			select {
			case pr = <-preps:
			default:
				return false, nil
			}
		}
		in := &inflated{pr: pr}
		if pr.err == nil && grow != nil {
			pr.err = grow(pr.size)
		}
		if pr.err == nil {
			in.cost = pool.Cost(pr.size)
		}
		slots[taken] = in
		taken++
		return true, nil
	}
	dispatch := func() {
		for next < len(shas) {
			if next == taken {
				if ok, _ := take(false); !ok {
					return
				}
			}
			in := slots[next]
			if in.pr.err != nil || in.cost > pool.Bytes || used+in.cost > pool.Bytes {
				return
			}
			select {
			case busy <- struct{}{}:
			default:
				return
			}
			in.dispatched, in.done = true, make(chan struct{})
			used += in.cost
			wg.Go(func() {
				defer func() {
					<-busy
					close(in.done)
				}()
				in.t, in.data, in.err = v.inflate(ctx, in.pr, nil)
			})
			next++
		}
	}
	for i, sha := range shas {
		if i == taken {
			if _, err := take(true); err != nil {
				return err
			}
		}
		dispatch()
		in := slots[i]
		slots[i] = nil
		if !in.dispatched {
			next = max(next, i+1)
			if in.pr.err != nil {
				return in.pr.err
			}
			t, d, err := v.inflate(ctx, in.pr, nil)
			if err := deliver(sha, t, d, err); err != nil {
				return err
			}
			continue
		}
		<-in.done
		err := deliver(sha, in.t, in.data, in.err)
		used -= in.cost
		if err != nil {
			return err
		}
	}
	return nil
}

// Has reports for each sha whether a pack of the repo holds it. It reads the pack indexes only.
func (s *Service) Has(ctx context.Context, repo Repo, shas []gitpack.SHA) ([]bool, error) {
	r, err := s.Reader(ctx, repo)
	if err != nil {
		return nil, err
	}
	return r.Has(ctx, shas)
}

// CommitInfo is the root tree, the parents and the committer time of a commit.
type CommitInfo struct {
	Tree    gitpack.SHA
	Parents []gitpack.SHA
	Time    time.Time
}

// Commit returns the tree, the parents and the committer time of a commit. It calls grow, when it is set, with the
// size of the commit before it reads it.
func (s *Service) Commit(ctx context.Context, repo Repo, sha gitpack.SHA, grow func(size int64) error) (CommitInfo, error) {
	v, err := s.view(ctx, repo)
	if err != nil {
		return CommitInfo{}, err
	}
	return v.commit(ctx, sha, grow)
}

func (v *view) commit(ctx context.Context, sha gitpack.SHA, grow func(size int64) error) (CommitInfo, error) {
	t, d, err := v.getSized(ctx, sha, grow)
	if err != nil {
		return CommitInfo{}, err
	}
	return parseCommitInfo(t, d)
}

// firstTime and lastTime are the seconds of the years 1 to 9999, the ones that a time in RFC 3339 can have.
const firstTime, lastTime = -62135596800, 253402300799

func parseCommitInfo(t gitpack.Type, d []byte) (CommitInfo, error) {
	if t != gitpack.Commit {
		return CommitInfo{}, ErrInvalid
	}
	tree, parents, rest, ok := gitpack.CommitHead(d)
	if !ok {
		return CommitInfo{}, ErrInvalid
	}
	when := midx.CommitTime(rest)
	if when < firstTime || when > lastTime {
		when = 0
	}
	return CommitInfo{Tree: tree, Parents: parents, Time: time.Unix(when, 0).UTC()}, nil
}

// commitWalkWindow is the size of the aligned pack ranges that a commit walk reads: the commits of a history lie near each
// other in a pack, so one read serves many.
const commitWalkBoundaryMax = 4 << 20

const commitWalkWindow = 256 << 10

// preloadLayers is the most layers that a walk loads at once before its first lookup.
const preloadLayers = 16

// preload starts to load the newest layers of the view together, and does not wait for them: a walk that needs a layer
// joins the load that is under way, and a walk that does not need it is not held up by it. A layer that fails to load
// fails the lookup that needs it.
func (v *view) preload(ctx context.Context) {
	go func() {
		var g errgroup.Group
		g.SetLimit(readWorkers)
		for i := len(v.layers) - 1; i >= 0 && i >= len(v.layers)-preloadLayers; i-- {
			g.Go(func() error {
				_, _ = v.handle(ctx, i)
				return nil
			})
		}
		_ = g.Wait()
	}()
}

// RawCommit is a commit as the object store holds it.
type RawCommit struct {
	SHA  gitpack.SHA
	Data []byte
}

// CommitWalk returns the commit sha and its ancestors breadth first, parents in the order of the commit, at most limit
// commits and maxBytes of commit data: it stops before a commit that would pass maxBytes, but always returns the
// first commit. A parent that the repository lacks ends that branch and is looked up once; the start commit must
// exist. Before it reads a commit it calls grow with the bytes of commit data that it holds so far and the footprint
// that the read may need, which is more than the data for a commit that the pack stores as a delta. A client that
// walks with Commit and the same limit visits the same commits, as far as the byte bound lets it.
func (s *Service) CommitWalk(ctx context.Context, repo Repo, sha gitpack.SHA, limit int, maxBytes int64, grow func(held, footprint int64) error) ([]RawCommit, error) {
	return s.CommitWalkNear(ctx, repo, sha, limit, maxBytes, grow, nil)
}

// CommitWalkNear is CommitWalk for a start whose history the kept walks of near probably share. It gives the same
// answer, and takes the commits that a kept walk holds from there. It uses near only when the walk itself is not kept
// and has more than its start.
func (s *Service) CommitWalkNear(ctx context.Context, repo Repo, sha gitpack.SHA, limit int, maxBytes int64, grow func(held, footprint int64) error, near *Near) (_ []RawCommit, err error) {
	key, err := walkKey(repo, sha, limit, maxBytes)
	if err != nil {
		return nil, err
	}
	s.wmu.Lock()
	gen := s.wgen
	s.wmu.Unlock()
	if a, ok, err := s.recallWalk(ctx, gen, key, sha, limit, maxBytes, grow); err != nil {
		return nil, err
	} else if ok {
		if grow != nil {
			if err := grow(walkBytes(a.commits), 0); err != nil {
				return nil, err
			}
		}
		return a.commits, nil
	}
	src := &walkSource{s: s, repo: repo, gen: gen, known: map[gitpack.SHA][]byte{}}
	ctx, end := StartSpan(ctx, "vcs.commit_walk", attribute.Int("limit", limit))
	var a walkAnswer
	defer func() { end(err, attribute.Int("commits", len(a.commits)), attribute.Int("kept_commits", src.given)) }()
	if limit >= walkSourceMin {
		src.near = near
	}
	a, complete, err := s.walkCommits(ctx, repo, sha, limit, maxBytes, grow, src)
	if err != nil {
		return nil, err
	}
	if complete {
		s.rememberWalk(repo, key, a, gen)
	}
	return a.commits, nil
}

// walkCommits reads the start commit from the repository, so a start that the repository lacks is not found, and every
// other commit from src when it has it. It starts to read ahead after src has its walks, so it reads ahead only what
// they lack.
func (s *Service) walkCommits(ctx context.Context, repo Repo, sha gitpack.SHA, limit int, maxBytes int64, grow func(held, footprint int64) error, src *walkSource) (walkAnswer, bool, error) {
	v, err := s.view(ctx, repo)
	if err != nil {
		return walkAnswer{}, false, err
	}
	v.window = commitWalkWindow
	v.walk = &walkLocs{misses: map[int]int{}, direct: map[gitpack.SHA]bool{}}
	ctx = withWarm(ctx)
	v.preload(ctx)
	ahead, charge := v.graphAhead(ctx, limit, src.known), int64(walkAheadCharge)
	if ahead != nil && grow != nil && grow(0, charge) != nil {
		ahead = nil
	}
	if ahead == nil {
		charge = 0
	}
	src.charge = charge
	n := 0
	seek := src.near != nil
	return runWalk(sha, limit, maxBytes, func(id gitpack.SHA, held int64, f *frontier) (gitpack.Type, []byte, error) {
		n++
		if id != sha {
			if seek {
				seek = false
				src.find(ctx, held)
			}
			if d := src.commit(ctx, held, id); d != nil {
				return gitpack.Commit, d, nil
			}
		}
		var before func(int64) error
		if grow != nil {
			before = func(footprint int64) error {
				if src.keep(held, footprint) {
					return nil
				}
				return grow(held, footprint+charge)
			}
		}
		if ahead != nil && !seek {
			ahead(id, f, n-1)
		}
		t, d, err := v.getSized(ctx, id, before)
		if errors.Is(err, errRelocate) {
			return v.getSized(ctx, id, before)
		}
		return t, d, err
	})
}

// runWalk is the walk itself over a source of commits: a full walk reads the repository, a derived one reads the answer
// of the parent. get returns ErrNotFound for a commit that the source lacks.
func runWalk(sha gitpack.SHA, limit int, maxBytes int64, get func(id gitpack.SHA, held int64, f *frontier) (gitpack.Type, []byte, error)) (a walkAnswer, complete bool, err error) {
	complete = true
	out := []RawCommit(nil)
	f := newFrontier(sha)
	var total int64
	for f.more() {
		if len(out) >= limit {
			a.stop = stopLimit
			break
		}
		id, ok := f.next()
		if !ok {
			break
		}
		if len(out) > 0 && total >= maxBytes {
			a.stop = stopBytes
			break
		}
		t, d, err := get(id, total, f)
		if errors.Is(err, ErrNotFound) && len(out) > 0 {
			complete = false
			continue
		}
		if err != nil {
			return a, false, err
		}
		if len(out) > 0 && total+int64(len(d)) > maxBytes {
			a.stop, a.boundary = stopBytes, d
			if len(d) > commitWalkBoundaryMax {
				complete = false
			}
			break
		}
		info, err := parseCommitInfo(t, d)
		if err != nil {
			return a, false, err
		}
		out = append(out, RawCommit{SHA: id, Data: d})
		total += int64(len(d))
		f.expand(info.Parents)
	}
	a.commits = out
	return a, complete, nil
}

// ErrNoPath is the failure of File for a path that names no file of the commit.
var ErrNoPath = errors.New("store: no such file")

// File returns the content of the file at path in the tree of a commit. It fails with ErrNoPath when a segment is
// missing or the path does not end at a file, and with ErrTooLarge when the file has more than max bytes. It calls
// grow with the bytes that it holds before it reads each object.
func (s *Service) File(ctx context.Context, repo Repo, commit gitpack.SHA, path string, max int64, grow func(size int64) error) ([]byte, error) {
	v, err := s.view(ctx, repo)
	if err != nil {
		return nil, err
	}
	info, err := v.commit(ctx, commit, grow)
	if err != nil {
		return nil, err
	}
	cur := info.Tree
	segs := strings.Split(path, "/")
	for i, seg := range segs {
		t, d, err := v.getSized(ctx, cur, grow)
		if err != nil {
			return nil, err
		}
		if t != gitpack.Tree || len(d) > maxTreeBytes {
			return nil, ErrInvalid
		}
		tree, err := parseEntries(ctx, cur, d)
		if err != nil {
			return nil, err
		}
		j := slices.IndexFunc(tree.Entries, func(e Entry) bool { return e.Name == seg })
		if j < 0 {
			return nil, ErrNoPath
		}
		e := tree.Entries[j]
		if last := i == len(segs)-1; last && !isBlobEntry(e) || !last && e.Mode != 0o40000 {
			return nil, ErrNoPath
		}
		cur = e.SHA
	}
	size, err := v.size(ctx, cur)
	if err != nil {
		return nil, err
	}
	if size > max {
		return nil, ErrTooLarge
	}
	_, data, err := v.getSized(ctx, cur, grow)
	return data, err
}

type Entry struct {
	Name string
	Mode uint32
	SHA  gitpack.SHA
	Size int64
}

type Tree struct {
	SHA     gitpack.SHA
	Entries []Entry
}

// TreeBulk returns a tree and its subtrees breadth first, until the entries
// returned reach maxEntries. Blob entries carry their size. Before it reads a
// tree, it calls grow with the tree bytes of the trees read so far and this
// one, taken from the pack index. It reads the trees of a batch together, and
// then the headers of their blobs in groups, so a bulk read costs a few rounds
// of reads, not one for each tree. A grow that answers ErrBulkStop ends the read before that tree, with the trees read so far,
// and is taken as nil for the first tree.
func (s *Service) TreeBulk(ctx context.Context, repo Repo, sha gitpack.SHA, maxEntries int, grow func(treeBytes int64) error) (out []Tree, err error) {
	ctx, end := StartSpan(ctx, "vcs.treebulk", attribute.Int("max_entries", maxEntries))
	var batches int
	var fill time.Duration
	defer func() {
		entries := 0
		for _, t := range out {
			entries += len(t.Entries)
		}
		end(err, attribute.Int("trees", len(out)), attribute.Int("entries", entries), attribute.Int("batches", batches), attribute.Float64("fill_sizes_ms", float64(fill)/1e6))
	}()
	v, err := s.view(ctx, repo)
	if err != nil {
		return nil, err
	}
	queue := []gitpack.SHA{sha}
	total, held := 0, int64(0)
	k := 0
	rd := newReader(v)
	pctx, pcancel := context.WithCancel(ctx)
	fctx, fcancel := context.WithCancel(ctx)
	var pwg sync.WaitGroup
	var fg errgroup.Group
	fg.SetLimit(treeFills)
	var fillNanos atomic.Int64
	defer func() {
		if err != nil {
			fcancel()
		}
		pcancel()
		pwg.Wait()
		ferr := fg.Wait()
		fcancel()
		if err == nil && ferr != nil {
			out, err = nil, ferr
		}
		fill = time.Duration(fillNanos.Load())
	}()
	type window struct {
		to    int
		done  chan struct{}
		known map[gitpack.SHA]int64
	}
	var wins []*window
	nextStart := 0
	topUp := func(consumed int) {
		for len(wins)-consumed < treeWindows && nextStart < len(queue) {
			w := &window{to: min(nextStart+treeAhead, len(queue)), done: make(chan struct{})}
			shas := slices.Clone(queue[nextStart:w.to])
			nextStart = w.to
			wins = append(wins, w)
			pwg.Add(1)
			go func() {
				defer pwg.Done()
				defer close(w.done)
				var inner sync.WaitGroup
				inner.Add(1)
				go func() {
					defer inner.Done()
					w.known = v.indexedSizes(pctx, sortedShas(shas))
				}()
				rd.Prefetch(pctx, shas)
				inner.Wait()
			}()
		}
	}
	fillFrom, pending := 0, 0
	startFill := func() {
		if fillFrom == len(out) {
			return
		}
		batch := out[fillFrom:len(out):len(out)]
		fillFrom, pending = len(out), 0
		fg.Go(func() error {
			t0 := s.clk.Now()
			err := v.fillSizes(fctx, rd, batch)
			fillNanos.Add(int64(s.clk.Now().Sub(t0)))
			return err
		})
	}
	stopped := false
	for wi := 0; k < len(queue) && !stopped && (len(out) == 0 || total < maxEntries); wi++ {
		topUp(wi)
		w := wins[wi]
		select {
		case <-w.done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		known := w.known
		first := len(out)
		for ; k < w.to && (len(out) == 0 || total < maxEntries); k++ {
			cur := queue[k]
			size, ok := known[cur]
			if !ok {
				if size, err = v.size(ctx, cur); err != nil {
					return nil, err
				}
			}
			held += size
			if err := grow(held); err != nil {
				switch {
				case errors.Is(err, ErrBulkStop) && len(out) > 0:
					stopped = true
				case errors.Is(err, ErrBulkStop):
				default:
					return nil, err
				}
				if stopped {
					break
				}
			}
			t, d, err := v.get(ctx, cur)
			if err != nil {
				return nil, err
			}
			if t != gitpack.Tree {
				return nil, ErrInvalid
			}
			if len(d) > maxTreeBytes {
				return nil, ErrInvalid
			}
			tree, err := parseEntries(ctx, cur, d)
			if err != nil {
				return nil, err
			}
			out = append(out, tree)
			total += len(tree.Entries)
			for _, e := range tree.Entries {
				if e.Mode == 0o40000 {
					queue = append(queue, e.SHA)
				}
			}
		}
		for _, t := range out[first:] {
			for _, e := range t.Entries {
				if isBlobEntry(e) {
					pending++
				}
			}
		}
		if pending >= max(s.fillBlobs, 1) {
			startFill()
		}
		batches++
	}
	startFill()
	return out, nil
}

func sortedShas(shas []gitpack.SHA) []gitpack.SHA {
	out := slices.Clone(shas)
	slices.SortFunc(out, func(a, b gitpack.SHA) int { return bytes.Compare(a[:], b[:]) })
	return slices.Compact(out)
}

func isBlobEntry(e Entry) bool { return e.Mode != 0o40000 && e.Mode != 0o160000 }

// OrderError is a pushed commit whose header git does not read, or that has a tree or a parent outside of its first
// lines.
type OrderError struct{ Commit gitpack.SHA }

func (e *OrderError) Error() string {
	return "store: the header of a commit is not in the git order: " + e.Commit.String()
}

func (e *OrderError) Is(target error) bool { return target == ErrInvalid }

// checkCommits is an OrderError when objs has a commit that is not in the order of git and that the repository does not
// hold.
func checkCommits(objs []gitpack.Object, has func([]gitpack.SHA) ([]bool, error)) error {
	var found []gitpack.SHA
	for _, o := range objs {
		if o.Type == gitpack.Commit && !gitpack.CommitInOrder(o.Data) {
			found = append(found, gitpack.Hash(o.Type, o.Data))
		}
	}
	if len(found) == 0 {
		return nil
	}
	held, err := has(found)
	if err != nil {
		return err
	}
	if i := slices.Index(held, false); i >= 0 {
		return &OrderError{found[i]}
	}
	return nil
}

// refuseDuplicateNames is ErrDuplicateName for a tree that names an entry twice, and nil for any other object.
func refuseDuplicateNames(t gitpack.Type, data []byte) error {
	if t == gitpack.Tree && hasDuplicateName(data) {
		return ErrDuplicateName
	}
	return nil
}

// hasDuplicateName reports whether the tree in data names an entry twice. Data that does not decode as a tree names none.
// Names in strictly rising byte order are distinct, so only a tree that leaves that order costs a set of its names.
func hasDuplicateName(data []byte) bool {
	rest, rising := data, true
	var prev []byte
	for first := true; len(rest) > 0; first = false {
		sp, nul := bytes.IndexByte(rest, ' '), bytes.IndexByte(rest, 0)
		if sp < 0 || nul < sp || len(rest) < nul+21 {
			return false
		}
		name := rest[sp+1 : nul]
		if !first && bytes.Compare(prev, name) >= 0 {
			rising = false
			break
		}
		prev, rest = name, rest[nul+21:]
	}
	if rising {
		return false
	}
	seen := map[string]struct{}{}
	for len(data) > 0 {
		sp, nul := bytes.IndexByte(data, ' '), bytes.IndexByte(data, 0)
		if sp < 0 || nul < sp || len(data) < nul+21 {
			return false
		}
		name := string(data[sp+1 : nul])
		if _, dup := seen[name]; dup {
			return true
		}
		seen[name] = struct{}{}
		data = data[nul+21:]
	}
	return false
}

// parseEntries decodes the entries of a tree. It leaves the size of each blob entry at 0.
func parseEntries(ctx context.Context, sha gitpack.SHA, data []byte) (Tree, error) {
	if hasDuplicateName(data) {
		return Tree{}, ErrDuplicateName
	}
	tree := Tree{SHA: sha}
	for len(data) > 0 {
		if err := ctx.Err(); err != nil {
			return Tree{}, err
		}
		sp := bytes.IndexByte(data, ' ')
		nul := bytes.IndexByte(data, 0)
		if sp < 0 || nul < sp || len(data) < nul+21 {
			return Tree{}, ErrInvalid
		}
		var mode uint32
		if _, err := fmt.Sscanf(string(data[:sp]), "%o", &mode); err != nil {
			return Tree{}, ErrInvalid
		}
		e := Entry{Name: string(data[sp+1 : nul]), Mode: mode}
		copy(e.SHA[:], data[nul+1:nul+21])
		tree.Entries = append(tree.Entries, e)
		data = data[nul+21:]
	}
	return tree, nil
}

// fillSizes sets the size of each blob entry of trees. It takes the sizes that the size files of the layers hold, and
// reads the headers of the other blobs sizeBatch at a time, with sizeWorkers reads at once, so the headers of a group stay in the read-ahead buffer until they are used.
func (v *view) fillSizes(ctx context.Context, rd *Reader, trees []Tree) error {
	var blobs []gitpack.SHA
	for _, t := range trees {
		for _, e := range t.Entries {
			if isBlobEntry(e) {
				blobs = append(blobs, e.SHA)
			}
		}
	}
	sorted := slices.Clone(blobs)
	slices.SortFunc(sorted, func(a, b gitpack.SHA) int { return bytes.Compare(a[:], b[:]) })
	sorted = slices.Compact(sorted)
	sizes := make(map[gitpack.SHA]int64, len(sorted))
	var mu sync.Mutex
	var g errgroup.Group
	g.SetLimit(sizeGroups)
	for from := 0; from < len(sorted); from += sizeBatch {
		g.Go(func() error {
			found := v.indexedSizes(ctx, sorted[from:min(from+sizeBatch, len(sorted))])
			mu.Lock()
			maps.Copy(sizes, found)
			mu.Unlock()
			return nil
		})
	}
	_ = g.Wait()
	blobs = slices.DeleteFunc(blobs, func(sha gitpack.SHA) bool { _, ok := sizes[sha]; return ok })
	for from := 0; from < len(blobs); from += sizeBatch {
		group := blobs[from:min(from+sizeBatch, len(blobs))]
		rd.prefetch(ctx, group, false, sizeWorkers)
		for _, sha := range group {
			if _, ok := sizes[sha]; ok {
				continue
			}
			o, err := v.locate(ctx, sha)
			if err != nil {
				return err
			}
			n, err := o.size()
			if err != nil {
				return ErrNotFound
			}
			sizes[sha] = n
		}
	}
	for _, t := range trees {
		for i := range t.Entries {
			if e := &t.Entries[i]; isBlobEntry(*e) {
				e.Size = sizes[e.SHA]
			}
		}
	}
	return nil
}

const (
	walkAhead       = 256
	walkAheadCharge = 2<<20 + 64<<10
)

func (v *view) graphAhead(ctx context.Context, limit int, known map[gitpack.SHA][]byte) func(id gitpack.SHA, f *frontier, walked int) {
	if !slices.ContainsFunc(v.layers, func(l midx.Entry) bool { return l.IsNative() && graphID(l) != "" }) {
		return nil
	}
	r := newReader(v)
	var kept map[gitpack.SHA]bool
	held := func(c gitpack.SHA) bool { return known[c] != nil }
	parents := func(c gitpack.SHA) ([]gitpack.SHA, bool) {
		if ctx.Err() != nil {
			return nil, false
		}
		if d := known[c]; d != nil {
			info, err := parseCommitInfo(gitpack.Commit, d)
			return info.Parents, err == nil
		}
		gc, ok, err := v.graphCommit(ctx, c)
		if err != nil || !ok {
			return nil, ok && err == nil
		}
		ps := make([]gitpack.SHA, len(gc.Parents))
		for i, p := range gc.Parents {
			ps[i] = gitpack.SHA(p)
		}
		return ps, true
	}
	last, off, native := -1, false, true
	return func(id gitpack.SHA, f *frontier, walked int) {
		if off || kept[id] || ctx.Err() != nil {
			return
		}
		if last >= 0 && walked-last < walkAheadMinRun && !native {
			off = true
			v.s.nst.aheadOff.Add(1)
			return
		}
		last = walked
		kept, native = r.prefetchKept(ctx, f.plan(id, walkAhead, limit-walked, parents, held))
	}
}

// walkAheadMinRun is the fewest commits that the walk must pop between two read aheads that place only names of git
// layers for the read ahead to go on. A graph that lacks commits, such as the graph of an import, which leaves out the
// commits that the pack stores as deltas, gives no parents for them, so the read aheads miss the commits that the walk
// reaches through them. Each read ahead then fetches a few git commits, one after another, ahead of the windows that the
// walk would read. A read ahead that places a native record never stops it, because a native layer has no windows.
const walkAheadMinRun = 32

func DuplicateName(data []byte) bool { return hasDuplicateName(data) }
