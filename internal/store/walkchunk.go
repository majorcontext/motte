package store

import (
	"bytes"
	"context"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"go.majorcontext.com/motte/internal/midx"
)

const (
	// chunkAfterMisses is the single block misses of one walk on one layer before the walk reads chunks of it: a short
	// walk, such as a log of a few commits, reads only the blocks that it needs.
	chunkAfterMisses = 8
	// chunkMinHits is the least number of blocks that the rest of the walk is expected to need from each chunk that it
	// reads, so a walk near its end does not read 128 blocks for one.
	chunkMinHits = 4
	// walkChunkBytes bounds the chunk bytes that one walk puts in the layer cache, so one walk evicts at most that much
	// of the blocks of other requests. Chunks share the layer cache and not a cache of their own, so the cache memory of
	// the process stays as it was.
	walkChunkBytes = 32 << 20
)

// walkChunks is the state of one commit walk that decides when a miss on a layer over the warm limit reads the
// aligned chunk of blocks around the block in place of the block alone.
type walkChunks struct {
	limit  int
	walked atomic.Int64
	mu     sync.Mutex
	misses map[string]int
	bytes  int64
}

type walkChunksKey struct{}

func withWalkChunks(ctx context.Context, limit int) (context.Context, *walkChunks) {
	wc := &walkChunks{limit: limit, misses: map[string]int{}}
	return context.WithValue(ctx, walkChunksKey{}, wc), wc
}

func walkChunksFrom(ctx context.Context) *walkChunks {
	wc, _ := ctx.Value(walkChunksKey{}).(*walkChunks)
	return wc
}

// take counts a miss on the layer key of blocks blocks and reports whether the walk reads a chunk of chunk blocks and
// n bytes for it. It charges n to the walk when it does.
func (wc *walkChunks) take(key string, blocks, chunk int, n int64) bool {
	left := int64(wc.limit) - wc.walked.Load()
	wc.mu.Lock()
	defer wc.mu.Unlock()
	wc.misses[key]++
	if wc.misses[key] <= chunkAfterMisses || left*int64(chunk) < chunkMinHits*int64(blocks) || wc.bytes+n > walkChunkBytes {
		return false
	}
	wc.bytes += n
	return true
}

// chunk reads the aligned chunk of blocks that holds block i of a layer into the layer cache when the walk of ctx has
// missed the layer often enough, and reports whether it did. A layer that a warm request reads whole never reaches it.
func (s *Service) chunk(ctx context.Context, h *layerH, l *dirLayer, i int) bool {
	wc := walkChunksFrom(ctx)
	if wc == nil || s.warmChunk < 2 || int64(l.dir.N)*midx.RecordSize <= s.warmBytes {
		return false
	}
	first := i / s.warmChunk * s.warmChunk
	last := min(first+s.warmChunk, l.dir.Blocks())
	off, _ := l.dir.BlockRange(first)
	endOff, endN := l.dir.BlockRange(last - 1)
	n := endOff + endN - off
	if !wc.take(h.key, l.dir.Blocks(), s.warmChunk, n) {
		return false
	}
	ch := s.shared(ctx, "chunk|"+h.key+"|"+strconv.Itoa(first), blockTimeout, func(load context.Context) (any, error) {
		held := min(readBudgetFactor*n, s.readBudget)
		if err := s.rflight.Acquire(load, held); err != nil {
			return nil, err
		}
		defer s.rflight.Release(held)
		b, err := s.st.GetRange(load, h.key, off, n)
		if err != nil {
			return nil, mapNotFound(err)
		}
		if int64(len(b)) != n {
			return nil, midx.ErrCorrupt
		}
		s.idxBytes.Add(n)
		s.wst.chunkReads.Add(1)
		s.wst.chunkBytes.Add(n)
		for blk := first; blk < last; blk++ {
			bo, bn := l.dir.BlockRange(blk)
			s.icache.put(blockKey{h.key, blk}, bytes.Clone(b[bo-off:bo-off+bn]), int(bn))
		}
		return nil, nil
	})
	select {
	case r := <-ch:
		if r.Err == nil {
			statsFrom(ctx).indexRead(n)
		}
		return r.Err == nil
	case <-ctx.Done():
		return false
	}
}

const (
	// frontierBatchMin is the least number of queued commits of a walk with no native graph that it looks up together:
	// a narrow history pops each name soon after it learns it, so a batch would read blocks that a single miss reads
	// anyway.
	frontierBatchMin = 16
	// frontierBatchMax bounds the names of one batch, as walkAhead bounds the read-ahead of a walk with a graph.
	frontierBatchMax = walkAhead
)

// frontierAhead reads, in runs, the index blocks that the queued commits of a wide walk need from each directory
// layer over the warm limit, so the walk then finds each of them in the layer cache and not one bucket read at a time.
func (v *view) frontierAhead(ctx context.Context) func(f *frontier) {
	scanned := 0
	return func(f *frontier) {
		fresh := min(f.pushed-scanned, len(f.queue))
		if len(f.queue) < frontierBatchMin || fresh < frontierBatchMin || ctx.Err() != nil {
			return
		}
		scanned = f.pushed
		var names []midx.SHA
		for _, id := range f.queue[len(f.queue)-fresh:] {
			if !f.seen[id] {
				names = append(names, midx.SHA(id))
				if len(names) == frontierBatchMax {
					break
				}
			}
		}
		slices.SortFunc(names, func(a, b midx.SHA) int { return bytes.Compare(a[:], b[:]) })
		v.s.wst.batchedNames.Add(int64(len(names)))
		for i := len(v.layers) - 1; i >= 0; i-- {
			if v.layers[i].Class == midx.ClassBlob || v.layers[i].IsNative() {
				continue
			}
			h, err := v.handle(ctx, i)
			if err != nil {
				return
			}
			if l, ok := h.rd.(*dirLayer); ok && int64(l.dir.N)*midx.RecordSize > v.s.warmBytes {
				if v.s.readIndexRuns(ctx, h, l, names) != nil {
					return
				}
			}
		}
	}
}
