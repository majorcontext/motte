package lower

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var lostServers atomic.Int64

// LostServers returns the number of in-tree FUSE servers of this process that ended while their mount was in use.
func LostServers() int64 { return lostServers.Load() }

// OpTimer times one operation of a transport. The operation reports its result with End.
type OpTimer = opTimer

// opTimer times one FUSE operation. The operation reports its result with done.
type opTimer struct {
	v     *VFS
	op    opKind
	start time.Time
	ot    *tel.OpTrace
	depth int
}

// begin starts timing a FUSE operation. The returned context lets the store calls of the operation link to its
// slow-operation span.
func (v *VFS) begin(ctx context.Context, op opKind) (context.Context, *opTimer) {
	ctx, ot := tel.NewOpTrace(ctx)
	return ctx, &opTimer{v: v, op: op, start: time.Now(), ot: ot, depth: -1}
}

// BeginOp starts timing an operation of a transport that has no FUSE node, such as a call of the merged view. The
// context lets the store calls of the operation link to its slow-operation span.
func (v *VFS) BeginOp(ctx context.Context, op OpKind) (context.Context, *OpTimer) {
	return v.begin(ctx, op)
}

// End records the result of the operation: its error, as the errno that a FUSE operation would answer, and the bytes
// that it moved.
func (t *opTimer) End(err error, n int64) {
	var errno syscall.Errno
	switch {
	case err == nil:
	case errors.As(err, &errno):
	default:
		errno = syscall.EIO
	}
	t.done(errno, n)
}

// at records the depth of the path of the operation. A slow-operation span carries the depth, never the path.
func (t *opTimer) at(p string) { t.depth = pathDepth(p) }

// done records the result of the operation: its errno and the bytes it moved.
func (t *opTimer) done(errno syscall.Errno, n int64) {
	d := time.Since(t.start)
	t.v.ms.record(t.op, d, errno, n)
	if t.op == opRead && errno == 0 {
		t.v.noteFirstRead()
	}
	if d >= slowThreshold(t.v.tel) {
		op := &slowOp{op: t.op, start: t.start, took: d, depth: t.depth, size: n, errno: errno, times: t.ot.Times()}
		if t.v.ms.slow.admit(op) {
			t.v.slowSpan(op, false)
		}
	}
}

func slowThreshold(t tel.Telemetry) time.Duration {
	if t.SlowOp > 0 {
		return t.SlowOp
	}
	return tel.DefaultSlowOp
}

// slowSpan emits the span of one slow operation, started at the start of the operation. kept marks the slowest open of
// an interval that had no span left for it.
func (v *VFS) slowSpan(o *slowOp, kept bool) {
	attrs := append(v.tel.Corr.SpanAttrs(),
		attribute.String("op", opNames[o.op]), attribute.Int("path_depth", o.depth), attribute.Int64("size", o.size),
		attribute.Bool("waited_on_store", o.times.Store > 0 || o.times.Running > 0), attribute.Int64("store_wait_us", o.times.Store.Microseconds()),
		attribute.Int("store_running", o.times.Running), attribute.Int64("store_running_us", o.times.RunningFor.Microseconds()),
		attribute.Int64("fetch_wait_us", o.times.Waits[tel.WaitFetch].Microseconds()), attribute.Int64("slot_wait_us", o.times.Waits[tel.WaitSlot].Microseconds()),
		attribute.Int64("lock_wait_us", o.times.Waits[tel.WaitLock].Microseconds()), attribute.Int64("local_write_us", o.times.Waits[tel.LocalWrite].Microseconds()),
		attribute.Int64("large_copy_us", o.times.Waits[tel.LargeCopy].Microseconds()),
		attribute.Int64("duration_us", o.took.Microseconds()), attribute.Bool("kept_slowest", kept))
	if o.errno != 0 {
		attrs = append(attrs, attribute.String("errno", errnoName(o.errno)))
	}
	_, sp := v.tel.SpanTracer().Start(context.Background(), "vfs.slow_op", trace.WithTimestamp(o.start), trace.WithAttributes(attrs...), trace.WithLinks(o.times.Links...))
	sp.End(trace.WithTimestamp(o.start.Add(o.took)))
}

// noteFirstRead logs how long the first read of the mount came after the volume was published.
func (v *VFS) noteFirstRead() {
	if !v.firstRead.CompareAndSwap(false, true) {
		return
	}
	v.tel.Log().Info("vfs.first_read", append(v.tel.Corr.LogAttrs(), slog.Int64("publish_to_first_read_ms", time.Since(v.published).Milliseconds()))...)
}

// startStats emits a vfs.stats record every interval until Close.
func (v *VFS) startStats(ctx context.Context) {
	every := v.tel.StatsEvery
	if every <= 0 {
		every = tel.DefaultStatsEvery
	}
	w := v.clk.TickerFunc(ctx, every, func() error { v.emitStats(false); return nil })
	v.waitStats = sync.OnceFunc(func() { _ = w.Wait() })
}

// emitStats writes the vfs.stats record of the interval that ends now.
func (v *VFS) emitStats(final bool) {
	var x extraStats
	x.cache = v.cacheShare()
	x.calls = v.calls.Take()
	kept, drops := v.ms.slow.take()
	x.slowDrops = drops
	emitStats(v.tel, context.Background(), &v.ms, x, final)
	if kept != nil {
		v.slowSpan(kept, true)
	}
}

// CallStats is the recorder of the control calls and of the store calls that they make.
func (v *VFS) CallStats() *tel.CallStats { return v.calls }

// cacheShare returns the tree and blob reads that each tier served since the last call.
func (v *VFS) cacheShare() cacheShare {
	v.shareMu.Lock()
	defer v.shareMu.Unlock()
	var now [7]uint64
	now[0], now[1] = uint64(v.c.TreeHits.Load()), uint64(v.c.TreeMisses.Load())
	now[2], now[3] = uint64(v.c.BlobHits.Load()), uint64(v.c.BlobMisses.Load())
	now[4] = uint64(v.c.ReadAheadFills.Load())
	now[5], now[6] = uint64(v.c.OwnSlotUses.Load()), uint64(v.c.LoneReads.Load())
	s := cacheShare{now[0] - v.lastShare[0], now[1] - v.lastShare[1], now[2] - v.lastShare[2], now[3] - v.lastShare[3], now[4] - v.lastShare[4], now[5] - v.lastShare[5], now[6] - v.lastShare[6]}
	v.lastShare = now
	return s
}

// statsState holds the fields of VFS that the observability code owns.
type statsState struct {
	ms        mountStats
	calls     *tel.CallStats
	firstRead atomic.Bool
	sketch    readSketch
	published time.Time
	shareMu   sync.Mutex
	lastShare [7]uint64
}

// pathDepth is the number of components of a slash-separated path; the empty path is the root.
func pathDepth(p string) int {
	if p == "" {
		return 0
	}
	return strings.Count(p, "/") + 1
}
