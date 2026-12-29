package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
	"weak"

	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/npack"
	"go.majorcontext.com/motte/meta"
)

// layerLoadTimeout bounds a layer load that callers share, which no single caller cancels.
const layerLoadTimeout = 2 * time.Minute

// layerH is a loaded layer: the index of one pack kept whole, or the directory of a layer file whose blocks of records
// are read when a lookup needs them.
type layerH struct {
	key   string
	entry midx.Entry
	packs []midx.Pack
	rd    layerReader
	il    idxLayer
	dl    dirLayer
	nl    nativeLayer
}

type blockKey struct {
	layer string
	blk   int
}

func (s *Service) layer(ctx context.Context, prefix string, e midx.Entry) (*layerH, error) {
	key := prefix + "/" + e.Key
	if h, ok := s.cachedHandle(key); ok {
		return h, nil
	}
	return s.joinLoad(ctx, key, e)
}

func (s *Service) cachedHandle(key string) (*layerH, bool) {
	h, ok := s.hcache.get(key)
	if !ok {
		h, ok = s.icache.get(key)
	}
	if !ok {
		return nil, false
	}
	s.hhits.Add(1)
	return h.(*layerH), true
}

// joinLoad returns the layer of key from a load that callers share. The load looks at the caches again, because an
// earlier load can end after the caller missed them and before it comes here.
func (s *Service) joinLoad(ctx context.Context, key string, e midx.Entry) (*layerH, error) {
	ch := s.shared(ctx, key, layerLoadTimeout, func(load context.Context) (any, error) {
		if h, ok := s.cachedHandle(key); ok {
			return loadedLayer{h: h, kept: true}, nil
		}
		s.hloads.Add(1)
		load, st := WithStats(load)
		h, read, err := s.loadHandle(load, key, e, st)
		return loadedLayer{h: h, read: read, waited: st.PermitNanos.Load()}, err
	})
	select {
	case r := <-ch:
		l, _ := r.Val.(loadedLayer)
		statsFrom(ctx).permitWait(l.waited)
		if r.Err != nil {
			return nil, r.Err
		}
		if !l.kept {
			statsFrom(ctx).handleLoad(l.read)
		}
		return l.h, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// loadHandle loads and keeps the handle of a layer, and returns the bytes that it read from the bucket, which st counts.
func (s *Service) loadHandle(ctx context.Context, key string, e midx.Entry, st *Stats) (*layerH, int64, error) {
	if e.IsNative() {
		h, size, release, err := s.loadNative(ctx, key, e)
		if err != nil {
			return nil, 0, err
		}
		defer release()
		s.keepHandle(key, h, size)
		return h, st.RangeBytes.Load() + st.IndexBytes.Load(), nil
	}
	release, err := s.admitLayerRead(ctx, layerReadBytes(e))
	if err != nil {
		return nil, 0, err
	}
	defer release()
	h, size, err := s.loadLayer(ctx, key, e)
	if err != nil {
		return nil, 0, err
	}
	s.keepHandle(key, h, size)
	return h, int64(size), nil
}

// loadedLayer is a loaded handle, the bytes that its load read from the bucket and the time that it waited for permits,
// or a handle that a cache kept. A load can read no bytes: the ranges of a native layer can be in the range cache.
type loadedLayer struct {
	h            *layerH
	read, waited int64
	kept         bool
}

// handleKept reports whether a cache holds the handle of key, without a mark of use.
func (s *Service) handleKept(key string) bool {
	_, inHandles := s.hcache.peek(key)
	_, inLayers := s.icache.peek(key)
	return inHandles || inLayers
}

// keepHandle charges a handle to the handle cache, or to the layer cache when it alone is larger than the bound of the
// handle cache, so that the handle cache never holds more than its bound and every handle stays charged. It counts the
// large handles whose charge evicted from the layer cache, which the warm-up reads as handle evictions.
func (s *Service) keepHandle(key string, h *layerH, size int) {
	if int64(size) > s.hcache.max {
		if s.icache.put(key, h, size) > 0 {
			s.hspills.Add(1)
		}
		return
	}
	s.hcache.put(key, h, size)
}

// handle returns layer i of the view. The first probe of a request goes through the layer cache; the next ones read a
// weak pointer, so a layer that the cache evicts is not kept alive outside its budget.
func (v *view) handle(ctx context.Context, i int) (*layerH, error) {
	if w := v.handles[i].Load(); w != nil {
		if h := w.Value(); h != nil {
			return h, nil
		}
	}
	h, err := v.s.layer(ctx, v.prefix, v.layers[i])
	if err != nil {
		return nil, err
	}
	w := weak.Make(h)
	v.handles[i].Store(&w)
	return h, nil
}

// admitLayerRead holds the read budget for a read of n bytes of a layer, as every read of a pack range does, so that
// the loads that a walk starts for layers it may need, and that outlive the request, stay inside the service bound.
func (s *Service) admitLayerRead(ctx context.Context, n int64) (func(), error) {
	return s.admitRead(ctx, readBudgetFactor*n)
}

// layerReadBytes is what a load of the layer reads and parses. The entry of an index layer has no size: a v2 index is
// 1072 bytes, 28 for each object and 8 more for each offset that does not fit in 31 bits, at most 36 for each object.
func layerReadBytes(e midx.Entry) int64 {
	if e.IsIndex() {
		return 1072 + 36*int64(e.Objects)
	}
	return int64(e.Dir)
}

func (s *Service) loadLayer(ctx context.Context, key string, e midx.Entry) (*layerH, int, error) {
	h := &layerH{key: key, entry: e}
	if e.IsIndex() {
		if len(e.Packs) != 1 {
			return nil, 0, midx.ErrCorrupt
		}
		data, err := s.st.Get(ctx, key)
		if err != nil {
			return nil, 0, mapNotFound(err)
		}
		s.idxBytes.Add(int64(len(data)))
		p, err := gitpack.NewPack(data, nil)
		if err != nil {
			return nil, 0, err
		}
		h.il.idx, h.packs = p, e.Packs
		h.rd = &h.il
		return h, len(data), nil
	}
	if e.Dir <= 0 || int64(e.Dir) > e.Size {
		return nil, 0, midx.ErrCorrupt
	}
	tail, err := s.st.GetRange(ctx, key, e.Size-int64(e.Dir), int64(e.Dir))
	if err != nil {
		return nil, 0, mapNotFound(err)
	}
	s.idxBytes.Add(int64(len(tail)))
	d, err := midx.Parse(tail, e.Size)
	if err != nil {
		return nil, 0, err
	}
	if d.N != e.Objects || len(d.Packs) != e.NPacks {
		return nil, 0, midx.ErrCorrupt
	}
	h.dl.dir, h.packs = d, d.Packs
	h.rd = &h.dl
	if len(e.Packs) == len(d.Packs) {
		h.packs = slices.Clone(d.Packs)
		for i, p := range e.Packs {
			if p.ID == h.packs[i].ID {
				h.packs[i].Key, h.packs[i].Idx = p.Key, p.Idx
			}
		}
	}
	return h, len(tail), nil
}

// placed is the place of one object: its pack and offset. e is the open pack when the caller asked for it. A caller that
// keeps many places asks for none and opens a pack from pk when it reads, so the places hold no cache of a pack.
type placed struct {
	sha  gitpack.SHA
	pk   midx.Pack
	meta bool
	e    *openPack
	off  int64
	nat  bool
	ne   npack.Entry
}

func (p placed) at() int64 {
	if p.nat {
		return int64(p.ne.Offset)
	}
	return p.off
}

// placeNamed is place that keeps the name of each object, and returns the names that it cannot place: those that no
// layer holds, and those that a layer holds with no pack entry.
func (v *view) placeNamed(ctx context.Context, shas []gitpack.SHA, open bool) ([]placed, []gitpack.SHA, error) {
	return v.placeSkipping(ctx, shas, open, nil)
}

func (v *view) placeSkipping(ctx context.Context, shas []gitpack.SHA, open bool, skip func(int, gitpack.SHA) bool) ([]placed, []gitpack.SHA, error) {
	var out []placed
	var rest []gitpack.SHA
	pending := slices.Clone(shas)
	for i := len(v.layers) - 1; i >= 0 && len(pending) > 0; i-- {
		ask, held := pending, []gitpack.SHA(nil)
		if skip != nil {
			ask = nil
			for _, sha := range pending {
				if skip(i, sha) {
					held = append(held, sha)
				} else {
					ask = append(ask, sha)
				}
			}
			if len(ask) == 0 {
				continue
			}
		}
		h, err := v.handle(ctx, i)
		if err != nil {
			return nil, nil, err
		}
		var byName []gitpack.SHA
		out, byName, pending, err = h.rd.place(ctx, layerAt{v, i, h}, ask, open, out)
		if err != nil {
			return nil, nil, err
		}
		rest = append(rest, byName...)
		if len(held) > 0 {
			pending = append(pending, held...)
			slices.SortFunc(pending, func(a, b gitpack.SHA) int { return bytes.Compare(a[:], b[:]) })
		}
	}
	return out, append(rest, pending...), nil
}

func (s *Service) blocks(ctx context.Context, h *layerH, l *dirLayer, idx []int) ([][]byte, error) {
	out := make([][]byte, len(idx))
	var g errgroup.Group
	g.SetLimit(readWorkers)
	for i, b := range idx {
		g.Go(func() (err error) {
			out[i], err = s.block(ctx, h, l, b)
			return err
		})
	}
	return out, g.Wait()
}

type warmKey struct{}

// withWarm marks the request as one that reads records all over a layer, such as a walk of commits whose names are
// spread by their hashes: a miss of a block reads the whole record region of a layer that is small enough, in few reads.
func withWarm(ctx context.Context) context.Context { return context.WithValue(ctx, warmKey{}, true) }

func warm(ctx context.Context) bool { return ctx.Value(warmKey{}) != nil }

type streamKey struct{}

func withStream(ctx context.Context) context.Context {
	return context.WithValue(ctx, streamKey{}, true)
}

// blockCache is the cache that keeps the blocks that the request reads: the stream block cache for a blob stream when it
// has a bound, the layer cache otherwise.
func (s *Service) blockCache(ctx context.Context) *clockCache {
	if s.scache.max > 0 && ctx.Value(streamKey{}) != nil {
		return s.scache
	}
	return s.icache
}

func (s *Service) cachedBlock(k blockKey) (any, bool) {
	if b, ok := s.icache.get(k); ok {
		return b, true
	}
	return s.scache.get(k)
}

// warmLayerBytes bounds the record region of a layer that a warm request reads whole.
const warmLayerBytes = 8 << 20

// warmSpanBlocks bounds what one miss of a warm request reads from a layer above warmLayerBytes to about 224 KiB, while a
// walk that needs most of the blocks still reads the layer in few reads.
const warmSpanBlocks = 32

// defaultWarmChunk is the number of blocks of one read of the record region: about 900 KiB. Each read holds three times
// its length of the read budget, so the budget bounds how many run at once.
const defaultWarmChunk = 128

// warmLayer reads the record region of a directory layer into the index cache in a few concurrent reads. Requests that
// ask for it together share one flight, which no single request cancels.
func (s *Service) warmLayer(ctx context.Context, h *layerH, l *dirLayer) error {
	ch := s.shared(ctx, "warm|"+h.key, layerLoadTimeout, func(load context.Context) (any, error) {
		var g errgroup.Group
		g.SetLimit(readWorkers)
		for first := 0; first < l.dir.Blocks(); first += s.warmChunk {
			g.Go(func() error {
				last := min(first+s.warmChunk, l.dir.Blocks())
				off, _ := l.dir.BlockRange(first)
				endOff, endN := l.dir.BlockRange(last - 1)
				release, err := s.admitRead(load, readBudgetFactor*(endOff+endN-off))
				if err != nil {
					return err
				}
				defer release()
				c, cancel := context.WithTimeout(load, blockTimeout)
				defer cancel()
				b, err := s.st.GetRange(c, h.key, off, endOff+endN-off)
				if err != nil {
					return mapNotFound(err)
				}
				if int64(len(b)) != endOff+endN-off {
					return midx.ErrCorrupt
				}
				s.idxBytes.Add(int64(len(b)))
				statsFrom(ctx).indexRead(int64(len(b)))
				for blk := first; blk < last; blk++ {
					bo, bn := l.dir.BlockRange(blk)
					s.icache.put(blockKey{h.key, blk}, bytes.Clone(b[bo-off:bo-off+bn]), int(bn))
				}
				return nil
			})
		}
		return nil, g.Wait()
	})
	select {
	case r := <-ch:
		return r.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// runGapBlocks is the largest gap between two missing blocks that a lookup of many names reads in one run: a read of
// up to 8 blocks of 7 KiB that it does not need costs less than a second bucket round trip. A run holds at most
// warmChunk blocks.
const runGapBlocks = 8

// blockRun is a run of near blocks that one request reads. ok is set before done closes.
type blockRun struct {
	blocks []int
	done   chan struct{}
	ok     bool
}

// runKey keeps the reads of builds and the reads ahead apart (see sharing).
type runKey struct {
	blockKey
	kind readKind
}

// readKind is a kind of reads that share a bucket read only with one another.
type readKind string

// sharing returns the kind of the reads of ctx. A read of a history build can wait behind the read share of builds, and
// a read of a bulk request behind the bounds of such reads, so no read of a small request may join one.
func sharing(ctx context.Context) readKind {
	switch {
	case ctx.Value(historyReadsKey{}) != nil:
		return "build-"
	case bucket.Ahead(ctx):
		return "ahead-"
	case bucket.Bulk(ctx):
		return "bulk-"
	}
	return ""
}

// claimRuns returns the blocks of need that no cache holds and nobody reads, as runs that the caller must read and end,
// and the runs of others that hold the rest. A reader fills the cache before it ends its run, so the look at the cache
// under the lock misses no block that was just read. One missing block is no run: block reads it.
func (s *Service) claimRuns(ckey string, kind readKind, need []int) (mine, others []*blockRun) {
	s.runMu.Lock()
	defer s.runMu.Unlock()
	var missing []int
	for _, b := range need {
		k := blockKey{ckey, b}
		if _, ok := s.cachedBlock(k); ok {
			continue
		}
		if r := s.runs[runKey{k, kind}]; r == nil {
			missing = append(missing, b)
		} else if !slices.Contains(others, r) {
			others = append(others, r)
		}
	}
	if len(missing) < 2 {
		return nil, others
	}
	for start := 0; start < len(missing); {
		end := start + 1
		for end < len(missing) && missing[end]-missing[end-1]-1 <= s.runGap && missing[end]-missing[start] < s.warmChunk {
			end++
		}
		r := &blockRun{blocks: missing[start:end], done: make(chan struct{})}
		for _, b := range r.blocks {
			s.runs[runKey{blockKey{ckey, b}, kind}] = r
		}
		mine, start = append(mine, r), end
	}
	return mine, others
}

func (s *Service) endRun(ckey string, kind readKind, r *blockRun, ok bool) {
	s.runMu.Lock()
	defer s.runMu.Unlock()
	for _, b := range r.blocks {
		delete(s.runs, runKey{blockKey{ckey, b}, kind})
	}
	r.ok = ok
	close(r.done)
}

// readRuns reads the blocks of need that the layer cache lacks in runs of near blocks, before a lookup of many names
// asks for them one window at a time. Each run takes three times its length of the read budget before its read. Requests
// that miss a block together share its read. When the reader of a run fails or leaves, the ones that wait read it.
func (s *Service) readRuns(ctx context.Context, key, ckey string, need []int, span func(i int) (int64, int64), keep func(i int, b []byte) ([]byte, error)) error {
	kind := sharing(ctx)
	cached := func(b int) bool { _, ok := s.cachedBlock(blockKey{ckey, b}); return ok }
	if need = slices.DeleteFunc(slices.Clone(need), cached); len(need) == 0 {
		return nil
	}
	for again := true; again; {
		again = false
		mine, others := s.claimRuns(ckey, kind, need)
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(readWorkers)
		for _, r := range mine {
			g.Go(func() (err error) {
				ok := false
				defer func() { s.endRun(ckey, kind, r, ok) }()
				err = s.readRun(gctx, key, ckey, r.blocks, span, keep)
				ok = err == nil
				return err
			})
		}
		if err := g.Wait(); err != nil {
			return err
		}
		for _, r := range others {
			select {
			case <-r.done:
				again = again || !r.ok
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return nil
}

func (s *Service) readRun(ctx context.Context, key, ckey string, run []int, span func(i int) (int64, int64), keep func(i int, b []byte) ([]byte, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	off, _ := span(run[0])
	lastOff, lastN := span(run[len(run)-1])
	n := lastOff + lastN - off
	release, err := s.admitRead(ctx, readBudgetFactor*n)
	if err != nil {
		return err
	}
	defer release()
	c, cancel := context.WithTimeout(ctx, blockTimeout)
	defer cancel()
	b, err := s.st.GetRange(c, key, off, n)
	if err != nil {
		return mapNotFound(err)
	}
	if int64(len(b)) != n {
		return midx.ErrCorrupt
	}
	s.idxBytes.Add(n)
	s.imisses.Add(int64(len(run)))
	statsFrom(ctx).indexRead(n)
	for _, i := range run {
		bo, bn := span(i)
		v, err := keep(i, bytes.Clone(b[bo-off:bo-off+bn]))
		if err != nil {
			return err
		}
		s.blockCache(ctx).put(blockKey{ckey, i}, v, cap(v))
	}
	return nil
}

// readIndexRuns reads a warm layer below warmMax whole, as block does on a miss: the blocks that it would read here
// leave block no miss, so a walk would read a few blocks for each batch of its read ahead.
func (s *Service) readIndexRuns(ctx context.Context, h *layerH, l *dirLayer, names []midx.SHA) error {
	need := l.dir.BlocksFor(names)
	if warm(ctx) && int64(l.dir.N)*midx.RecordSize <= s.warmMax && slices.ContainsFunc(need, func(b int) bool {
		_, ok := s.cachedBlock(blockKey{h.key, b})
		return !ok
	}) {
		return s.warmLayer(ctx, h, l)
	}
	return s.readBlocks(ctx, h, l, s.spans(ctx, l, need))
}

func (s *Service) readBlocks(ctx context.Context, h *layerH, l *dirLayer, need []int) error {
	return s.readRuns(ctx, h.key, h.key, need, l.dir.BlockRange, func(_ int, b []byte) ([]byte, error) { return b, nil })
}

// spans widens the blocks of a warm request on a layer that is too large to warm whole to the aligned spans that hold
// them: the names of a history are spread over the layer by their hashes, so a walk would otherwise read about one
// block for each commit.
func (s *Service) spans(ctx context.Context, l *dirLayer, need []int) []int {
	if !warm(ctx) || int64(l.dir.N)*midx.RecordSize <= s.warmMax || s.warmSpan <= 1 {
		return need
	}
	var out []int
	for _, b := range need {
		first := b / s.warmSpan * s.warmSpan
		if len(out) > 0 && out[len(out)-1] >= first {
			continue
		}
		for i := first; i < min(first+s.warmSpan, l.dir.Blocks()); i++ {
			out = append(out, i)
		}
	}
	return out
}

func (s *Service) block(ctx context.Context, h *layerH, l *dirLayer, i int) ([]byte, error) {
	k := blockKey{h.key, i}
	if b, ok := s.cachedBlock(k); ok {
		s.ihits.Add(1)
		return b.([]byte), nil
	}
	if warm(ctx) && int64(l.dir.N)*midx.RecordSize <= s.warmMax {
		if err := s.warmLayer(ctx, h, l); err != nil {
			return nil, err
		}
		if b, ok := s.icache.get(k); ok {
			s.ihits.Add(1)
			return b.([]byte), nil
		}
	}
	if span := s.spans(ctx, l, []int{i}); len(span) > 1 {
		if err := s.readBlocks(ctx, h, l, span); err != nil {
			return nil, err
		}
		if b, ok := s.cachedBlock(k); ok {
			s.ihits.Add(1)
			return b.([]byte), nil
		}
	}
	s.imisses.Add(1)
	off, n := l.dir.BlockRange(i)
	ctx, cancel := context.WithTimeout(ctx, blockTimeout)
	defer cancel()
	b, err := s.st.GetRange(ctx, h.key, off, n)
	if err != nil {
		return nil, mapNotFound(err)
	}
	if int64(len(b)) != n {
		return nil, midx.ErrCorrupt
	}
	s.idxBytes.Add(n)
	statsFrom(ctx).indexRead(n)
	s.blockCache(ctx).put(k, b, len(b))
	return b, nil
}

func (s *Service) readLayer(h *layerH) midx.ReadFunc {
	return func(ctx context.Context, off, n int64) ([]byte, error) {
		b, err := s.st.GetRange(ctx, h.key, off, n)
		s.idxBytes.Add(int64(len(b)))
		return b, mapNotFound(err)
	}
}

// loadManifest returns the manifest of repo and its generation, with a Layers slice that the caller may change. A repo
// with no manifest has an empty manifest of generation 0.
func (s *Service) loadManifest(ctx context.Context, repo Repo) (midx.Manifest, int64, error) {
	m, row, err := s.loadManifestRow(ctx, repo)
	m.Layers = slices.Clone(m.Layers)
	return m, row.Generation, err
}

type manifestSince interface {
	ManifestSince(ctx context.Context, repo string, have int64) (meta.Manifest, error)
}

// loadManifestRow returns the manifest of repo as the decoded value of the cache when the generation of the row is the
// one that the cache holds, and decodes the body only when the generation differs. The caller must not change the
// result. The generation is the truth: a cache entry that another service made stale costs one reload.
func (s *Service) loadManifestRow(ctx context.Context, repo Repo) (midx.Manifest, meta.Manifest, error) {
	name := repo.String()
	cached, have := s.mcache.get(name)
	var row meta.Manifest
	var err error
	if r, ok := s.index.(manifestSince); ok && have {
		row, err = r.ManifestSince(ctx, name, cached.gen)
	} else {
		row, err = s.index.Manifest(ctx, name)
	}
	if errors.Is(err, meta.ErrNotFound) {
		s.mcache.drop(name)
		return midx.Manifest{}, meta.Manifest{}, nil
	}
	if err != nil {
		return midx.Manifest{}, meta.Manifest{}, err
	}
	out := meta.Manifest{Generation: row.Generation, Pending: row.Pending}
	if have && row.Generation < cached.gen {
		s.mcache.drop(name)
	}
	if have && row.Generation == cached.gen {
		statsFrom(ctx).manifest(cached.bytes, cached.packs)
		return cached.m, out, nil
	}
	if len(row.Body) == 0 {
		if row.Generation > 0 {
			statsFrom(ctx).manifest(0, 0)
		}
		return midx.Manifest{}, out, nil
	}
	s.manifestDecodes.Add(1)
	m, err := midx.DecodeManifest(row.Body)
	if err != nil {
		return m, out, err
	}
	e := &manifestEntry{repo: name, gen: row.Generation, m: m, bytes: int64(len(row.Body)), packs: manifestPacks(m)}
	s.mcache.put(e)
	statsFrom(ctx).manifest(e.bytes, e.packs)
	return m, out, nil
}

func indexEntry(p midx.Pack, objects int) midx.Entry {
	p = p.Keyed()
	return midx.Entry{Key: p.Idx, Objects: objects, Bytes: p.Bytes, NPacks: 1, Packs: []midx.Pack{p}}
}

const manifestRetries = 64

// The steps that write a manifest, for the counters of its swaps: a write adds a pack, and maintenance replaces layers.
const (
	stepAdd = iota
	stepReplace
	manifestSteps
)

// ManifestSteps names the steps of MaintStats.ManifestSwaps.
var ManifestSteps = [manifestSteps]string{stepAdd: "add", stepReplace: "replace"}

// updateManifest applies f to the current manifest and stores the result with a compare and swap. f returns false to
// leave the manifest as it is. f may run more than once, and it runs on the goroutine of another writer of the same
// repository, so it must touch only what the caller reads after updateManifest returns. The step counts the swap.
// The requests of one repository queue up and one of them, the leader, applies a batch of them to one manifest with
// one swap (see group commit in the architecture), so concurrent writes of one process never lose a swap to each other.
func (s *Service) updateManifest(ctx context.Context, repo Repo, step int, f func(*midx.Manifest) (bool, error)) error {
	return s.queueManifest(ctx, repo, &manifestReq{f: f, step: step})
}

func (s *Service) queueManifest(ctx context.Context, repo Repo, r *manifestReq) error {
	q := s.manifestQueue(repo)
	step := r.step
	r.wake, r.done = make(chan struct{}, 1), make(chan struct{})
	q.mu.Lock()
	if len(q.pending) >= maxManifestQueue {
		q.mu.Unlock()
		return fmt.Errorf("%w: %d writes of %s wait for its manifest", ErrBusy, maxManifestQueue, repo)
	}
	if step == stepReplace {
		// A replace is a merge that a burst waits for: it goes ahead of the writes that queued before it, and waits for
		// the batch in progress only.
		q.pending = slices.Insert(q.pending, 0, r)
	} else {
		q.pending = append(q.pending, r)
	}
	lead := !q.busy
	q.busy = true
	q.mu.Unlock()
	for {
		if lead {
			s.leadBatch(ctx, repo, q)
			lead = false
		}
		select {
		case <-r.done:
			return r.err
		case <-r.wake:
			lead = true
		case <-ctx.Done():
			if q.leave(r) {
				return ctx.Err()
			}
			<-r.done
			return r.err
		}
	}
}

// maxManifestQueue is the most writes of one repository that wait for their manifest. A write past it fails with
// ErrBusy. maxManifestBatch is the most that one swap takes.
const (
	maxManifestQueue = 1024
	maxManifestBatch = 256
	batchTimeout     = 30 * time.Second
)

type manifestReq struct {
	f    func(*midx.Manifest) (bool, error)
	step int
	// add is set for a write of a plain pack, which a batch may take into one layer.
	add      *pendingAdd
	combined bool
	// tail is the tail run of the manifest that the batch of the request stored.
	tail int
	wake chan struct{}
	done chan struct{}
	err  error
}

// pendingAdd is the layer of one pushed pack with the bytes of its index and its size file, so that a batch of such
// writes makes one layer from them in memory.
type pendingAdd struct {
	entry midx.Entry
	idx   []byte
	zfile []byte
}

type manifestQueue struct {
	mu      sync.Mutex
	pending []*manifestReq
	busy    bool
}

func (s *Service) manifestQueue(repo Repo) *manifestQueue {
	q, _ := s.manifestQueues.LoadOrStore(repo.String(), &manifestQueue{})
	return q.(*manifestQueue)
}

// leadBatch takes the oldest requests of q, applies them to the manifest and ends them, and then hands the lead to the
// oldest request that still waits, so no request leads more than one batch and none waits behind a leader that serves
// others for ever. The batch runs on a context that the caller cannot cancel, because the other requests of the batch
// need its result.
func (s *Service) leadBatch(ctx context.Context, repo Repo, q *manifestQueue) {
	q.mu.Lock()
	n := min(len(q.pending), maxManifestBatch)
	batch := slices.Clone(q.pending[:n])
	q.pending = slices.Delete(q.pending, 0, n)
	q.mu.Unlock()
	bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), batchTimeout)
	s.applyBatch(bctx, repo, batch)
	cancel()
	q.mu.Lock()
	q.handoff()
	q.mu.Unlock()
}

// leave removes r from the queue when it still waits, and reports whether it did. A request that was made the next
// leader and leaves passes the lead on, so the lead is never lost.
func (q *manifestQueue) leave(r *manifestReq) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	i := slices.Index(q.pending, r)
	if i < 0 {
		return false
	}
	q.pending = slices.Delete(q.pending, i, i+1)
	select {
	case <-r.wake:
		q.handoff()
	default:
	}
	return true
}

// handoff makes the oldest waiting request the leader, or ends the lead when none waits. The caller holds q.mu. The
// wake channel has room for the one token, so the send never blocks.
func (q *manifestQueue) handoff() {
	if len(q.pending) == 0 {
		q.busy = false
		return
	}
	q.pending[0].wake <- struct{}{}
}

// applyBatch runs the functions of batch in order over one manifest, and stores it with one compare and swap. A function
// that fails ends its request with its error and leaves the manifest as it was before it. A lost swap reads the manifest
// again, waits a random time that grows with the tries, and runs every function again. After manifestRetries lost swaps
// the requests fail with ErrBusy, which the service answers with 503.
func (s *Service) applyBatch(ctx context.Context, repo Repo, batch []*manifestReq) {
	var combined *midx.Entry
	finish := func(err error) {
		if combined != nil {
			_ = s.discard(ctx, repo, err, combined.Key, combined.Sizes)
		}
		for _, r := range batch {
			if r.err == nil {
				r.err = err
			}
			close(r.done)
		}
	}
	step := batch[0].step
	if adds := groupOf(addsOf(batch), s.mergePacks); len(adds) >= 2 {
		if e, err := s.combineAdds(ctx, repo, adds); err == nil {
			combined = &e
			var superseded []string
			for _, r := range adds {
				r.combined = true
				if k := r.add.entry.Sizes; k != "" {
					superseded = append(superseded, k)
				}
			}
			if err := s.index.RetireFiles(ctx, repo.String(), superseded, s.clk.Now()); err != nil {
				finish(err)
				return
			}
		}
	}
	for try := range manifestRetries {
		m, gen, err := s.loadManifest(ctx, repo)
		if err != nil {
			finish(err)
			return
		}
		changed := false
		for _, r := range batch {
			r.err = nil
			if r.combined {
				continue
			}
			cand := m
			cand.Layers = slices.Clone(m.Layers)
			ch, err := r.f(&cand)
			if err != nil {
				r.err = err
			} else if ch {
				m, changed = cand, true
			}
		}
		if combined != nil {
			m.Layers = append(m.Layers, *combined)
			changed = true
		}
		if !changed {
			finish(nil)
			return
		}
		body, err := m.Encode()
		if err != nil {
			finish(err)
			return
		}
		next, err := s.index.SwapManifest(ctx, repo.String(), gen, body)
		s.stats.manifestSwaps[step].Add(1)
		if err == nil {
			s.mcache.put(&manifestEntry{repo: repo.String(), gen: next, m: m, bytes: int64(len(body)), packs: manifestPacks(m)})
			tail := s.tailRun(m.Layers)
			for _, r := range batch {
				r.tail = tail
			}
		}
		if !errors.Is(err, meta.ErrManifestStale) {
			finish(err)
			return
		}
		s.stats.manifestConflicts[step].Add(1)
		if err := backoff(ctx, try); err != nil {
			finish(err)
			return
		}
	}
	finish(fmt.Errorf("%w: the manifest of %s changes too fast", ErrBusy, repo))
}

// backoff waits a random time from half to all of min(2 ms << try, 64 ms), or until ctx ends.
func backoff(ctx context.Context, try int) error {
	d := min(2*time.Millisecond<<min(try, 5), 64*time.Millisecond)
	d = d/2 + rand.N(d/2+1)
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// appendPack adds the pack that putPack stored as the newest layer, and merges the small layers at the tail.
func (s *Service) appendPack(ctx context.Context, repo Repo, pk midx.Pack, idx []byte, graph []midx.Commit, sizes string, zfile []byte, class string) error {
	_, err := s.addPack(ctx, repo, pk, idx, graph, sizes, zfile, class)
	return err
}

// addPack is appendPack that reports whether it added a layer. A pack of class midx.ClassLarge that any layer already
// holds, also a merged one, adds none: its ID names the blob, so it is the same blob.
func (s *Service) addPack(ctx context.Context, repo Repo, pk midx.Pack, idx []byte, graph []midx.Commit, sizes string, zfile []byte, class string) (bool, error) {
	n, err := gitpack.IdxCount(idx[:min(len(idx), gitpack.IdxHeadBytes)])
	if err != nil {
		return false, err
	}
	e := indexEntry(pk, n)
	e.Sizes, e.Class = sizes, class
	if len(graph) > 0 {
		prefix, err := repoPrefix(repo)
		if err != nil {
			return false, err
		}
		if e, err = s.withGraph(ctx, repo, prefix, pk.ID, e, graph); err != nil {
			return false, err
		}
	}
	added := false
	f := func(m *midx.Manifest) (bool, error) {
		added = false
		for i, l := range m.Layers {
			if class == midx.ClassLarge && slices.ContainsFunc(l.Packs, func(p midx.Pack) bool { return p.ID == pk.ID }) {
				return false, nil
			}
			if l.IsIndex() && l.Packs[0].ID == pk.ID {
				graph, size := l.Graph == "" && e.Graph != "", l.Sizes == "" && e.Sizes != ""
				if !graph && !size {
					return false, nil
				}
				if graph {
					m.Layers[i].Graph, m.Layers[i].Commits, m.Layers[i].GraphSize = e.Graph, e.Commits, e.GraphSize
				}
				if size {
					m.Layers[i].Sizes = e.Sizes
				}
				return true, nil
			}
		}
		m.Layers = append(m.Layers, e)
		added = true
		return true, nil
	}
	r := &manifestReq{f: f, step: stepAdd}
	if class == "" && len(graph) == 0 && zfile != nil {
		r.add = &pendingAdd{entry: e, idx: idx, zfile: zfile}
	}
	if err := s.queueManifest(ctx, repo, r); err != nil {
		return false, s.discard(ctx, repo, err, append(entryKeys(e), pk.FileKey(), pk.IdxKey())...)
	}
	s.afterWrite(ctx, repo, r.tail)
	return added, nil
}

// groupOf returns the longest run of adds, from the oldest, that one layer may take: at most inlineMaxObjects records, as
// a tail merge may make, and at most CompactMaxBytes of packs, so the layer keeps the byte guard of a merge, which
// would otherwise leave small packs in a layer that no compaction takes, and at most the small packs that the tail
// compaction takes. The other adds make their own layers.
func groupOf(adds []*manifestReq, maxSmallPacks int) []*manifestReq {
	objects, packs, bytes := 0, 0, int64(0)
	for i, r := range adds {
		objects += r.add.entry.Objects
		packs += max(r.add.entry.NPacks, 1)
		bytes += r.add.entry.Bytes
		if objects > inlineMaxObjects || bytes > CompactMaxBytes || midx.SmallRunTooBig(packs, bytes, maxSmallPacks, tailMaxBytes) {
			return adds[:i]
		}
	}
	return adds
}

func addsOf(batch []*manifestReq) []*manifestReq {
	var out []*manifestReq
	for _, r := range batch {
		if r.add != nil {
			out = append(out, r)
		}
	}
	return out
}

// combineAdds makes one layer file from the layers of several pushed packs, from the bytes of their indexes and size
// files that the writes hold, so it reads no bucket object. A batch of n writes then adds one layer, not n, and the
// layers of a burst grow with its batches, which a tail merge can follow, and not with its writes.
func (s *Service) combineAdds(ctx context.Context, repo Repo, adds []*manifestReq) (midx.Entry, error) {
	prefix, err := repoPrefix(repo)
	if err != nil {
		return midx.Entry{}, err
	}
	packs := make([]midx.Pack, len(adds))
	ins := make([]midx.Iter, len(adds))
	objects, bytes := 0, int64(0)
	for i, r := range adds {
		a := r.add
		z, err := midx.ParseSizes(a.zfile, a.entry.Objects)
		if err != nil {
			return midx.Entry{}, err
		}
		idx := a.idx
		read := func(_ context.Context, off, n int64) ([]byte, error) {
			if n < 0 || off+n > int64(len(idx)) {
				return idx[min(off, int64(len(idx))):], nil
			}
			return idx[off : off+n], nil
		}
		ins[i] = midx.WithSizes(idxRecords{gitpack.NewIdxIter(ctx, a.entry.Objects, read)}, z)
		packs[i] = a.entry.Packs[0]
		objects += a.entry.Objects
		bytes += a.entry.Bytes
	}
	l, seen, err := midx.Merge(ctx, ins, packs, objects, func(in int, rec midx.Record) (midx.Record, error) {
		rec.Ord = uint32(in)
		return rec, nil
	})
	if err != nil {
		return midx.Entry{}, err
	}
	if seen != objects {
		return midx.Entry{}, fmt.Errorf("store: combine read %d records of %d", seen, objects)
	}
	key := uniqueKey(l.Key, writeID())
	var zkey string
	var g errgroup.Group
	g.Go(func() error { _, err := s.st.Create(ctx, prefix+"/"+key, l.Data); return err })
	g.Go(func() (err error) { zkey, err = s.sizeObject(ctx, repo, prefix, l.Sizes, l.Objects); return })
	if err := g.Wait(); err != nil {
		return midx.Entry{}, err
	}
	return midx.Entry{Key: key, Objects: l.Objects, Bytes: bytes, NPacks: len(packs), Packs: packs, Size: int64(len(l.Data)), Dir: l.Dir, Sizes: zkey}, nil
}
