package store

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"golang.org/x/sync/semaphore"

	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/npack"
)

var MergeNeed = mergeNeed

func SizedLayer(objects int) midx.Entry { return midx.Entry{Objects: objects, Sizes: "midx/x.sz"} }

func SetNames(s *Service, n gitpack.Names) { s.names = n }

// OpCacheUsed is the charge that the op log cache holds.
func (s *Service) OpCacheUsed() int64 { return s.opcache.used.Load() }

// WriteEveryPut makes every put of s write its pack, held objects too.
func WriteEveryPut(s *Service) { s.heldCheck = 0 }

// SetDrainGap sets a function that a drain that queues for the slot calls after it registered and before it waits.
func SetDrainGap(s *Service, f func()) { s.gap = f }

// SetFillBlobs sets the blobs that a bulk tree read gathers before a fill.
func SetFillBlobs(s *Service, n int) { s.fillBlobs = n }

// WithWarmChunkBlocks sets the blocks of one read of a warm layer, and WithRawReadBudget the read budget with no lower
// bound, so a test can make a layer need several reads that the budget admits one at a time.
func WithWarmChunkBlocks(n int) Option { return func(s *Service) { s.warmChunk = n } }

// WithRunGapBlocks sets the largest gap between missing blocks that one run of a lookup of many names reads.
func WithRunGapBlocks(n int) Option { return func(s *Service) { s.runGap = n } }

func WithWarmLayerBytes(n int64) Option { return func(s *Service) { s.warmMax = n } }

func WithWarmSpanBlocks(n int) Option { return func(s *Service) { s.warmSpan = n } }

// DirBlocks is the key, the number of blocks and the record region bytes of the directory layer of repo with the most
// blocks, and for each name the block that a lookup of it alone reads, or -1.
func DirBlocks(s *Service, repo Repo, names []gitpack.SHA) (key string, blocks int, region int64, need []int, err error) {
	v, err := s.view(context.Background(), repo)
	if err != nil {
		return "", 0, 0, nil, err
	}
	var best *dirLayer
	for i := range v.layers {
		h, err := v.handle(context.Background(), i)
		if err != nil {
			return "", 0, 0, nil, err
		}
		if l, ok := h.rd.(*dirLayer); ok && (best == nil || l.dir.Blocks() > best.dir.Blocks()) {
			best, key = l, h.key
		}
	}
	if best == nil {
		return "", 0, 0, nil, ErrNotFound
	}
	need = make([]int, len(names))
	for j, sha := range names {
		need[j] = -1
		if b := best.dir.BlocksFor([]midx.SHA{sha}); len(b) == 1 {
			need[j] = b[0]
		}
	}
	return key, best.dir.Blocks(), int64(best.dir.N) * midx.RecordSize, need, nil
}

func WithRawReadBudget(n int64) Option {
	return func(s *Service) { s.setReadBudget(n) }
}

// WaitForKeptWalks waits until the walks that the service keeps in the background are stored.
func WaitForKeptWalks(s *Service) { s.keepers.Wait() }

// WalkBytes is the encoded walk of tip: derived from the kept walk of its parent, or computed in full.
func WalkBytes(s *Service, repo Repo, tip gitpack.SHA, limit int, maxBytes int64, derive bool) ([]byte, bool, error) {
	var a walkAnswer
	ok := true
	var err error
	if derive {
		a, ok, err = s.deriveWalk(context.Background(), 0, walkJob{repo: repo, tip: tip}, limit, maxBytes, nil)
	} else {
		a, ok, err = s.walkCommits(context.Background(), repo, tip, limit, maxBytes, nil, &walkSource{})
	}
	return encodeWalk(a, time.Time{}), ok, err
}

const WalkRetention = walkMemoMax + walkPruneEvery

// PendingTip is the tip of the queued job of the ref, and whether there is one.
func PendingTip(s *Service, repo Repo, ref string) (gitpack.SHA, bool) {
	s.preMu.Lock()
	defer s.preMu.Unlock()
	j, ok := s.prePending[repo.String()+"\x00"+ref]
	return j.tip, ok
}

// TreeIndexBytes is the index of the tree of a commit, derived from the kept index of the tree of its parent, or built
// from all the trees.
func TreeIndexBytes(s *Service, repo Repo, commit gitpack.SHA, derive bool) ([]byte, error) {
	ctx := context.Background()
	ensure := func(int64) error { return nil }
	info, err := s.Commit(ctx, repo, commit, nil)
	if err != nil {
		return nil, err
	}
	if derive {
		return s.deriveTreeIndex(ctx, repo, info, ensure)
	}
	return s.buildTreeIndex(ctx, repo, info.Tree, ensure)
}

// KeepTreeIndexForTest stores the index of the tree now, and reports whether it is kept.
func (s *Service) KeepTreeIndexForTest(repo Repo, tree gitpack.SHA, b []byte) bool {
	key, err := treeKey(repo, tree)
	return err == nil && s.createFenced(repo, key, b, "tree index")
}

// DeriveForTest derives the index of the tree of a commit with the reservation that ensure gives.
func DeriveForTest(s *Service, repo Repo, commit gitpack.SHA, ensure func(int64) error) ([]byte, error) {
	info, err := s.Commit(context.Background(), repo, commit, nil)
	if err != nil {
		return nil, err
	}
	return s.deriveTreeIndex(context.Background(), repo, info, ensure)
}

// CompactTailForTest runs the compaction of the small packs and reports whether it compacted.
func (s *Service) CompactTailForTest(repo Repo) bool {
	return s.compactTail(context.Background(), repo)
}

func ShrinkLevel(s *Service, repo Repo) int { return s.shrinkLevel(repo, "compact") }

func LayerCount(s *Service, repo Repo) (int, error) {
	m, _, err := s.loadManifest(context.Background(), repo)
	return len(m.Layers), err
}

var ShrinkBudget = shrinkBudget

func ShrinkCut(s *Service, repo Repo)       { s.shrinkCut(repo, "compact", 0) }
func ShrinkIdle(s *Service, repo Repo) bool { return s.shrinkIdle(repo, "compact") }
func ForgetRepo(s *Service, repo Repo)      { s.Forget(repo, nil) }

func ShrinkHeld(s *Service, repo Repo) bool { return s.shrinkHeld(repo, "compact") }

// PutPackUnchecked stores a pack and its index with no check of either.
func (s *Service) PutPackUnchecked(ctx context.Context, repo Repo, id string, idx, pack []byte) error {
	return s.putPack(ctx, repo, id, idx, pack, nil, nil)
}

func SetTailLimits(s *Service, trigger, packs int) { s.tailMin, s.tailPacks = trigger, packs }

func SetMaxPushBases(s *Service, n int64) { s.maxBases = n }

func SetMaxTreeBytes(s *Service, n int64) { s.maxTreeBytes = n }
func SmallPacks(s *Service, repo Repo) int {
	n, _ := s.smallPacks(context.Background(), repo)
	return n
}

func SetMergePacks(s *Service, n int) { s.mergePacks = n }

func PutKeptWalk(s *Service, repo Repo, name string, at time.Time) error {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return err
	}
	head := make([]byte, walkHeader)
	copy(head, walkMagic)
	binary.BigEndian.PutUint64(head[4:12], uint64(at.UnixNano()))
	binary.BigEndian.PutUint64(head[12:20], walkHeader)
	_, err = s.st.Create(context.Background(), prefix+"/walks/"+name, head)
	return err
}

func PruneCursor(s *Service, repo Repo) (string, bool) {
	prefix, _ := repoPrefix(repo)
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.pruned[prefix+"/walks"]
	return r.after, ok
}

func PruneFences(s *Service) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pruneGen)
}

func (s *Service) PutNativeForTest(ctx context.Context, repo Repo, objs []gitpack.Object, have func(gitpack.SHA) bool) (midx.Entry, error) {
	return s.putNative(ctx, repo, objs, npack.WriterOptions{Have: have})
}

func (s *Service) SetNativeLoadBudgetForTest(n int64) {
	s.nload, s.nloadMax = semaphore.NewWeighted(n), n
}

const NativeFixedBytes = nativeFixedBytes

func (s *Service) SetNativeCapForTest(n int) { s.ncap = n }

func DropLayers(s *Service) {
	s.icache.removeIf(func(any) bool { return true }, nil)
	s.hcache.removeIf(func(any) bool { return true }, nil)
	s.scache.removeIf(func(any) bool { return true }, nil)
}

// JoinLoadForTest loads the newest layer as a caller does that missed the caches just before another load of it ended.
func JoinLoadForTest(ctx context.Context, s *Service, repo Repo) error {
	v, err := s.view(ctx, repo)
	if err != nil {
		return err
	}
	e := v.layers[len(v.layers)-1]
	_, err = s.joinLoad(ctx, v.prefix+"/"+e.Key, e)
	return err
}

// WithLayerCacheBytes sets the bound of the layer cache.
func WithLayerCacheBytes(n int64) Option { return func(s *Service) { s.icache = newClockCache(n) } }

// WithHandleCacheBytes sets the bound of the handle cache.
func WithHandleCacheBytes(n int64) Option { return func(s *Service) { s.hcache = newClockCache(n) } }

// ScanBlocksForTest charges blocks of records of n bytes in all to the layer cache, as a stream of many blobs does.
func ScanBlocksForTest(s *Service, n int64) {
	for i := 0; n > 0; i++ {
		s.icache.put(blockKey{"scan", i}, []byte{0}, 64<<10)
		n -= 64 << 10
	}
}

func (r *Reader) NativeStatsForTest() NativeStats { return r.v.s.NativeStats() }

func AheadBatch(start gitpack.SHA, want int, parents func(gitpack.SHA) ([]gitpack.SHA, bool)) []gitpack.SHA {
	f := newFrontier(start)
	id, _ := f.next()
	return f.plan(id, want, want, parents, func(gitpack.SHA) bool { return false })
}

const (
	WalkAheadCharge = walkAheadCharge
	WalkSourceTime  = walkSourceTime
)

// WithMemoryBudget sets the request memory budget that walks and their precompute reserve from.
func WithMemoryBudget(n int64) Option {
	return func(s *Service) { s.budget = semaphore.NewWeighted(n) }
}

// WithNativeEdit changes each native file that s writes before s checks it, so a test can stand for a writer defect.
func WithNativeEdit(f func([]byte)) Option { return func(s *Service) { s.nedit = f } }

const MidxBlockBytes = midx.BlockRecords * midx.RecordSize
const BlockTimeout = blockTimeout

func SetStreamBlockBytes(s *Service, n int64) { s.scache = newClockCache(n) }

// BuildMarked reports whether a bucket read of ctx takes the read share of history builds.
func BuildMarked(ctx context.Context) bool { return ctx.Value(historyReadsKey{}) != nil }

// WithHistoryLargeBytes lowers the bound of the large frame of history answers.
func WithHistoryLargeBytes(n int64) Option { return func(s *Service) { s.hist.large = n } }

func (s *Service) ManifestDecodes() int64 { return s.manifestDecodes.Load() }

func GraphCommits(s *Service, repo Repo) (int, error) {
	m, _, err := s.loadManifest(context.Background(), repo)
	n := 0
	for _, l := range m.Layers {
		n += l.Commits
	}
	return n, err
}

func SetConvertForTest(s *Service, high, low int) { s.convertHigh, s.convertLow = high, low }

func SetConvertPartForTest(s *Service, n int64) { s.convertPart = n }

func ConvertStepForTest(ctx context.Context, s *Service, repo Repo, d time.Duration) (did, cut bool, err error) {
	c, stop := s.stepCtx(ctx, d)
	defer stop()
	did, err = s.convertNative(c, repo, DefaultBudgets().Compact)
	return did, s.cutBeforeWrites(c), err
}

func ConvertForTest(ctx context.Context, s *Service, repo Repo, bytes int64) (bool, error) {
	b := DefaultBudgets().Compact
	if bytes > 0 {
		b.Bytes = bytes
	}
	return s.convertNative(ctx, repo, b)
}

func LayerClasses(s *Service, repo Repo) ([]string, error) {
	m, _, err := s.loadManifest(context.Background(), repo)
	var out []string
	for _, l := range m.Layers {
		out = append(out, l.Class)
	}
	return out, err
}

func PlaceWarmForTest(ctx context.Context, s *Service, repo Repo, shas []gitpack.SHA) (int, error) {
	v, err := s.view(ctx, repo)
	if err != nil {
		return 0, err
	}
	sorted := slices.Clone(shas)
	slices.SortFunc(sorted, func(a, b gitpack.SHA) int { return bytes.Compare(a[:], b[:]) })
	found, _, err := v.placeNamed(withWarm(ctx), sorted, false)
	return len(found), err
}

func WithIndexCacheBytesForTest(n int64) Option {
	return func(s *Service) { s.icache = newClockCache(n) }
}
