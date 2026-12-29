package lower

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

const DefaultPrefetchWait = 5 * time.Second

var chunkFills, batchFills, largeBuilds atomic.Int64

// LayerFills returns the prefetches of layers of this process that read chunks, and those that read store.ChunkWorth
// bytes or more in batches because no chunk was there for them. A prefetch that lacked less counts as neither. tooLarge counts the builds of chunks
// that store.ErrBuildTooLarge refused or ended.
func LayerFills() (chunks, batches, tooLarge int64) {
	return chunkFills.Load(), batchFills.Load(), largeBuilds.Load()
}

func (v *VFS) startPrefetch(open context.Context) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(open))
	v.cancelPrefetch = cancel
	v.treesReady = make(chan struct{})
	entries, wait, bytes := v.cfg.PrefetchTreeEntries, v.cfg.PrefetchWait, v.cfg.PrefetchBlobBytes
	if entries <= 0 {
		entries = store.DefaultPrefetchTreeEntries
	}
	if wait <= 0 {
		wait = DefaultPrefetchWait
	}
	v.waitCap = make(chan struct{})
	capTimer := time.AfterFunc(wait, func() { close(v.waitCap) })
	v.stopCap = func() { capTimer.Stop() }
	if bytes <= 0 {
		bytes = store.DefaultPrefetchBlobBytes
	}
	v.prefetchWG.Add(1)
	quiet := store.Busy()
	go func() {
		defer v.prefetchWG.Done()
		defer quiet()
		ctx, root := v.tel.StartRoot(ctx, "vfs.layer.prefetch")
		start := v.clk.Now()
		tctx, tsp := v.tel.Start(ctx, "vfs.layer.prefetch.trees")
		tp, terr := v.c.PrefetchTrees(tctx, v.base, entries)
		close(v.treesReady)
		tsp.SetAttributes(attribute.Int("trees", tp.Trees), attribute.Int("entries", tp.Entries), attribute.Int("calls", tp.Calls), attribute.Bool("complete", tp.Complete))
		tel.FinishTyped(tsp, terr)
		treesMS := float64(v.clk.Now().Sub(start)) / 1e6
		cctx, csp := v.tel.Start(ctx, "vfs.layer.prefetch.chunks")
		cp, cerr := v.c.PrefetchChunks(cctx, v.base, v.cfg.LayerKey, entries, bytes)
		csp.SetAttributes(attribute.Int("listed", cp.Listed), attribute.Int("read", cp.Read), attribute.Int("blobs", cp.Blobs), attribute.Int64("bytes", cp.Bytes), attribute.Float64("rested_ms", float64(cp.Rested)/1e6))
		tel.FinishTyped(csp, cerr)
		bctx, bsp := v.tel.Start(ctx, "vfs.layer.prefetch.blobs")
		bp, berr := v.c.PrefetchBlobs(bctx, v.base, entries, bytes-cp.Bytes)
		bsp.SetAttributes(attribute.Int("blobs", bp.Blobs), attribute.Int64("bytes", bp.Bytes), attribute.Int("held", bp.Held), attribute.Bool("complete", bp.Complete), attribute.Float64("rested_ms", float64(bp.Rested)/1e6))
		tel.FinishTyped(bsp, berr)
		source := "held"
		if cp.Read > 0 {
			source = "chunks"
			chunkFills.Add(1)
		} else if bp.Blobs > 0 {
			source = "batches"
			if bp.Bytes >= store.ChunkWorth {
				batchFills.Add(1)
			}
		}
		outcome := "done"
		switch {
		case ctx.Err() != nil:
			outcome = "stopped"
		case terr != nil || berr != nil:
			outcome = "failed"
		case !tp.Complete || !bp.Complete:
			outcome = "partial"
		}
		took := float64(v.clk.Now().Sub(start)) / 1e6
		v.tel.Log().InfoContext(ctx, "vfs.layer.fill", append([]any{slog.String("tree", v.base.String()), slog.String("source", source), slog.String("outcome", outcome),
			slog.Float64("duration_ms", took), slog.Float64("trees_ms", treesMS), slog.Int("blobs", cp.Blobs+bp.Blobs), slog.Int64("bytes", cp.Bytes+bp.Bytes),
			slog.Int("held", max(0, bp.Held-cp.Small)), slog.Int("chunks", cp.Read)}, v.tel.Corr.LogAttrs()...)...)
		tel.FinishTyped(root, nil, attribute.Int("entries", tp.Entries), attribute.Int("trees", tp.Trees), attribute.Int("tree_calls", tp.Calls),
			attribute.Float64("trees_ms", treesMS), attribute.Int("chunks", cp.Read), attribute.Int("chunk_blobs", cp.Blobs), attribute.Int64("chunk_bytes", cp.Bytes), attribute.Int("blobs", bp.Blobs), attribute.Int64("bytes", bp.Bytes), attribute.Int("held", bp.Held),
			attribute.Float64("duration_ms", took), attribute.String("outcome", outcome))
		quiet()
		if outcome == "done" && v.cfg.LayerKey != "" {
			v.buildChunks(ctx, entries)
		}
	}()
}

// buildChunks gives the layer its chunks when it has none.
func (v *VFS) buildChunks(ctx context.Context, entries int) {
	ctx, sp := v.tel.StartRoot(ctx, "vfs.layer.chunks.build")
	out, err := v.c.BuildChunks(ctx, v.base, v.cfg.LayerKey, entries)
	if errors.Is(err, store.ErrBuildTooLarge) {
		largeBuilds.Add(1)
	}
	tel.FinishTyped(sp, err, attribute.String("state", out.State), attribute.Int("reused", out.Reused), attribute.Int("built", out.Built), attribute.Int64("stored", out.Stored), attribute.Int64("fetched", out.Fetched))
}

func (v *VFS) awaitTrees(ctx context.Context) syscall.Errno {
	if v.treesReady == nil {
		return 0
	}
	select {
	case <-v.treesReady:
		return 0
	default:
	}
	select {
	case <-v.treesReady:
		return 0
	case <-v.waitCap:
		return 0
	case <-ctx.Done():
		return syscall.EINTR
	}
}
