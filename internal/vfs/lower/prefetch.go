package lower

import (
	"context"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

const DefaultPrefetchWait = 5 * time.Second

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
	go func() {
		defer v.prefetchWG.Done()
		ctx, root := v.tel.StartRoot(ctx, "vfs.layer.prefetch")
		start := v.clk.Now()
		tctx, tsp := v.tel.Start(ctx, "vfs.layer.prefetch.trees")
		tp, terr := v.c.PrefetchTrees(tctx, v.base, entries)
		close(v.treesReady)
		tsp.SetAttributes(attribute.Int("trees", tp.Trees), attribute.Int("entries", tp.Entries), attribute.Int("calls", tp.Calls), attribute.Bool("complete", tp.Complete))
		tel.FinishTyped(tsp, terr)
		treesMS := float64(v.clk.Now().Sub(start)) / 1e6
		bctx, bsp := v.tel.Start(ctx, "vfs.layer.prefetch.blobs")
		bp, berr := v.c.PrefetchBlobs(bctx, v.base, entries, bytes)
		bsp.SetAttributes(attribute.Int("blobs", bp.Blobs), attribute.Int64("bytes", bp.Bytes), attribute.Int("held", bp.Held), attribute.Bool("complete", bp.Complete), attribute.Float64("rested_ms", float64(bp.Rested)/1e6))
		tel.FinishTyped(bsp, berr)
		outcome := "done"
		switch {
		case ctx.Err() != nil:
			outcome = "stopped"
		case terr != nil || berr != nil:
			outcome = "failed"
		case !tp.Complete || !bp.Complete:
			outcome = "partial"
		}
		tel.FinishTyped(root, nil, attribute.Int("entries", tp.Entries), attribute.Int("trees", tp.Trees), attribute.Int("tree_calls", tp.Calls),
			attribute.Float64("trees_ms", treesMS), attribute.Int("blobs", bp.Blobs), attribute.Int64("bytes", bp.Bytes), attribute.Int("held", bp.Held),
			attribute.Float64("duration_ms", float64(v.clk.Now().Sub(start))/1e6), attribute.String("outcome", outcome))
	}()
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
