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

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/midx"
	"github.com/majorcontext/motte/meta"
)

// layerLoadTimeout bounds a layer load that callers share, which no single caller cancels.
const layerLoadTimeout = 2 * time.Minute

// layerH is a loaded layer: the index of one pack kept whole, or the directory of a layer file whose blocks of records
// are read when a lookup needs them.
type layerH struct {
	key   string
	entry midx.Entry
	packs []midx.Pack
	idx   *gitpack.Pack
	dir   *midx.Dir
}

type blockKey struct {
	layer string
	blk   int
}

func (s *Service) layer(ctx context.Context, prefix string, e midx.Entry) (*layerH, error) {
	key := prefix + "/" + e.Key
	if h, ok := s.icache.get(key); ok {
		s.ihits.Add(1)
		return h.(*layerH), nil
	}
	ch := s.loads.DoChan(key, func() (any, error) {
		s.imisses.Add(1)
		load, cancel := context.WithTimeout(context.WithoutCancel(ctx), layerLoadTimeout)
		defer cancel()
		release, err := s.admitLayerRead(load, layerReadBytes(e))
		if err != nil {
			return nil, err
		}
		defer release()
		h, size, err := s.loadLayer(load, key, e)
		if err != nil {
			return nil, err
		}
		s.icache.put(key, h, size)
		return h, nil
	})
	select {
	case r := <-ch:
		if r.Err != nil {
			return nil, r.Err
		}
		return r.Val.(*layerH), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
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
	cost := min(readBudgetFactor*n, s.readBudget)
	if err := s.rflight.Acquire(ctx, cost); err != nil {
		return nil, err
	}
	return func() { s.rflight.Release(cost) }, nil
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
		h.idx, h.packs = p, e.Packs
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
	h.dir, h.packs = d, d.Packs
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

// lookup finds sha in a layer, in the pack ord of the layer, or in any pack when ord is negative.
func (s *Service) lookup(ctx context.Context, h *layerH, sha gitpack.SHA, ord int) (int, int64, bool, error) {
	if h.idx != nil {
		if ord > 0 {
			return 0, 0, false, nil
		}
		off, ok := h.idx.Lookup(sha)
		return 0, off, ok, nil
	}
	r, ok, err := h.dir.Lookup(ctx, sha, ord, func(ctx context.Context, i int) ([]byte, error) { return s.block(ctx, h, i) })
	return int(r.Ord), int64(r.Off), ok, err
}

// place finds the pack and offset of each name of shas, sorted and distinct, newest layer first. A layer probes its
// names in one pass and reads each block of records once, at most readWorkers at a time.
func (v *view) place(ctx context.Context, shas []gitpack.SHA) (map[*openPack][]int64, error) {
	out := map[*openPack][]int64{}
	found, _, err := v.placeNamed(ctx, shas, true)
	for _, p := range found {
		out[p.e] = append(out[p.e], p.off)
	}
	return out, err
}

// placed is the place of one object: its pack and offset. e is the open pack when the caller asked for it. A caller that
// keeps many places asks for none and opens a pack from pk when it reads, so the places hold no cache of a pack.
type placed struct {
	sha  gitpack.SHA
	pk   midx.Pack
	meta bool
	e    *openPack
	off  int64
}

// placeNamed is place that keeps the name of each object, and returns the names that no layer holds.
func (v *view) placeNamed(ctx context.Context, shas []gitpack.SHA, open bool) ([]placed, []gitpack.SHA, error) {
	place := func(sha gitpack.SHA, pk midx.Pack, meta bool, off int64) placed {
		p := placed{sha: sha, pk: pk, meta: meta, off: off}
		if open {
			p.e = v.s.openPack(v.prefix, pk, meta)
		}
		return p
	}
	var out []placed
	pending := slices.Clone(shas)
	for i := len(v.layers) - 1; i >= 0 && len(pending) > 0; i-- {
		h, err := v.handle(ctx, i)
		if err != nil {
			return nil, nil, err
		}
		keep := pending[:0]
		if h.idx != nil {
			for _, sha := range pending {
				if off, ok := h.idx.Lookup(sha); ok {
					out = append(out, place(sha, h.packs[0], h.entry.Class == midx.ClassMeta, off))
				} else {
					keep = append(keep, sha)
				}
			}
			pending = keep
			continue
		}
		names := make([]midx.SHA, len(pending))
		for j, sha := range pending {
			names[j] = sha
		}
		recs, found, err := h.dir.LookupMany(ctx, names, func(ctx context.Context, idx []int) ([][]byte, error) {
			return v.s.blocks(ctx, h, idx)
		})
		if err != nil {
			return nil, nil, err
		}
		for j, sha := range pending {
			if found[j] {
				out = append(out, place(sha, h.packs[recs[j].Ord], h.entry.Class == midx.ClassMeta, int64(recs[j].Off)))
			} else {
				keep = append(keep, sha)
			}
		}
		pending = keep
	}
	return out, pending, nil
}

func (s *Service) blocks(ctx context.Context, h *layerH, idx []int) ([][]byte, error) {
	out := make([][]byte, len(idx))
	var g errgroup.Group
	g.SetLimit(readWorkers)
	for i, b := range idx {
		g.Go(func() (err error) {
			out[i], err = s.block(ctx, h, b)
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

// warmLayerBytes bounds the record region of a layer that a warm request reads whole.
const warmLayerBytes = 8 << 20

// defaultWarmChunk is the number of blocks of one read of the record region: about 900 KiB. Each read holds three times
// its length of the read budget, so the budget bounds how many run at once.
const defaultWarmChunk = 128

// warmLayer reads the record region of a directory layer into the index cache in a few concurrent reads. Requests that
// ask for it together share one flight, which no single request cancels.
func (s *Service) warmLayer(ctx context.Context, h *layerH) error {
	ch := s.loads.DoChan("warm|"+h.key, func() (any, error) {
		load, cancel := context.WithTimeout(context.WithoutCancel(ctx), layerLoadTimeout)
		defer cancel()
		var g errgroup.Group
		g.SetLimit(readWorkers)
		for first := 0; first < h.dir.Blocks(); first += s.warmChunk {
			g.Go(func() error {
				last := min(first+s.warmChunk, h.dir.Blocks())
				off, _ := h.dir.BlockRange(first)
				endOff, endN := h.dir.BlockRange(last - 1)
				held := min(readBudgetFactor*(endOff+endN-off), s.readBudget)
				if err := s.rflight.Acquire(load, held); err != nil {
					return err
				}
				defer s.rflight.Release(held)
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
				for blk := first; blk < last; blk++ {
					bo, bn := h.dir.BlockRange(blk)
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

func (s *Service) block(ctx context.Context, h *layerH, i int) ([]byte, error) {
	k := blockKey{h.key, i}
	if b, ok := s.icache.get(k); ok {
		s.ihits.Add(1)
		return b.([]byte), nil
	}
	if warm(ctx) && h.dir != nil && int64(h.dir.N)*midx.RecordSize <= warmLayerBytes {
		if err := s.warmLayer(ctx, h); err != nil {
			return nil, err
		}
		if b, ok := s.icache.get(k); ok {
			s.ihits.Add(1)
			return b.([]byte), nil
		}
	}
	s.imisses.Add(1)
	off, n := h.dir.BlockRange(i)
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
	s.icache.put(k, b, len(b))
	return b, nil
}

func (s *Service) readLayer(h *layerH) midx.ReadFunc {
	return func(ctx context.Context, off, n int64) ([]byte, error) {
		b, err := s.st.GetRange(ctx, h.key, off, n)
		s.idxBytes.Add(int64(len(b)))
		return b, mapNotFound(err)
	}
}

// loadManifest returns the manifest of repo and its generation. A repo with no manifest has an empty manifest of
// generation 0.
func (s *Service) loadManifest(ctx context.Context, repo Repo) (midx.Manifest, int64, error) {
	row, err := s.index.Manifest(ctx, repo.String())
	if errors.Is(err, meta.ErrNotFound) {
		return midx.Manifest{}, 0, nil
	}
	if err != nil {
		return midx.Manifest{}, 0, err
	}
	m, err := midx.DecodeManifest(row.Body)
	return m, row.Generation, err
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
	wake     chan struct{}
	done     chan struct{}
	err      error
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
		_, err = s.index.SwapManifest(ctx, repo.String(), gen, body)
		s.stats.manifestSwaps[step].Add(1)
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
	s.mergeTail(ctx, repo)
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
