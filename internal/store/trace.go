package store

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"go.majorcontext.com/motte/internal/bucket"
)

var tracer = otel.Tracer("go.majorcontext.com/motte/internal/store")

// Stats counts what one request read from the store. A handler puts one in the context with WithStats and reads it when
// the request ends. A nil *Stats counts nothing.
type Stats struct {
	Objects, Bytes, Layers, RangeReads, RangeBytes, RangeHits, RangeMisses, IndexReads, IndexBytes, HandleLoads, HandleBytes, MaxDepth, SlotWaitNanos atomic.Int64
	PrefetchReads, DemandReads, MissReads, BaseReads, Packs, ProbeNanos, ReadNanos, PermitNanos                                                       atomic.Int64
	packs                                                                                                                                             sync.Map
	ManifestRead                                                                                                                                      atomic.Bool
	HeldChecked, HeldNanos, HeldAll                                                                                                                   atomic.Int64
	ManifestBytes, ManifestPacks                                                                                                                      atomic.Int64
	UploadWaitNanos, Reserved                                                                                                                         atomic.Int64
}

// readCause is why a request reads a range of a pack.
type readCause int

const (
	causeDemand readCause = iota
	causePrefetch
	causeMiss
	causeBase
)

type causeKey struct{}

func withCause(ctx context.Context, c readCause) context.Context {
	return context.WithValue(ctx, causeKey{}, c)
}

type statsKey struct{}

// WithStats returns ctx with a Stats that the reads of the request fill.
func WithStats(ctx context.Context) (context.Context, *Stats) {
	st := &Stats{}
	ctx = bucket.WithPermitWait(ctx, func(d time.Duration) { st.PermitNanos.Add(int64(d)) })
	return context.WithValue(ctx, statsKey{}, st), st
}

// StatsFrom returns the Stats of a request, or nil.
func StatsFrom(ctx context.Context) *Stats { return statsFrom(ctx) }

// AddSlotWait adds the time a request waited for a weighted slot.
func (s *Stats) AddSlotWait(d time.Duration) {
	if s != nil {
		s.SlotWaitNanos.Add(int64(d))
	}
}

// AddUploadWait adds the time an upload waited for a place to read its body.
func (s *Stats) AddUploadWait(d time.Duration) {
	if s != nil {
		s.UploadWaitNanos.Add(int64(d))
	}
}

// Reserve records a reservation of bytes: the span of the request shows the largest one.
func (s *Stats) Reserve(bytes int64) {
	if s == nil {
		return
	}
	for cur := s.Reserved.Load(); bytes > cur && !s.Reserved.CompareAndSwap(cur, bytes); cur = s.Reserved.Load() {
	}
}

func statsFrom(ctx context.Context) *Stats {
	st, _ := ctx.Value(statsKey{}).(*Stats)
	return st
}

func (s *Stats) layer() {
	if s != nil {
		s.Layers.Add(1)
	}
}

func (s *Stats) object(n, depth int) {
	if s == nil {
		return
	}
	s.Objects.Add(1)
	s.Bytes.Add(int64(n))
	for {
		cur := s.MaxDepth.Load()
		if int64(depth) <= cur || s.MaxDepth.CompareAndSwap(cur, int64(depth)) {
			return
		}
	}
}

func (s *Stats) rangeRead(ctx context.Context, pack string, n int, took time.Duration) {
	if s == nil {
		return
	}
	s.RangeReads.Add(1)
	s.RangeBytes.Add(int64(n))
	s.ReadNanos.Add(int64(took))
	if _, seen := s.packs.LoadOrStore(pack, struct{}{}); !seen {
		s.Packs.Add(1)
	}
	c, _ := ctx.Value(causeKey{}).(readCause)
	[...]*atomic.Int64{causeDemand: &s.DemandReads, causePrefetch: &s.PrefetchReads, causeMiss: &s.MissReads, causeBase: &s.BaseReads}[c].Add(1)
}

func (s *Stats) probe(took time.Duration) {
	if s != nil {
		s.ProbeNanos.Add(int64(took))
	}
}

func (s *Stats) indexRead(n int64) {
	if s != nil {
		s.IndexReads.Add(1)
		s.IndexBytes.Add(n)
	}
}

func (s *Stats) permitWait(nanos int64) {
	if s != nil {
		s.PermitNanos.Add(nanos)
	}
}

func (s *Stats) handleLoad(n int64) {
	if s != nil {
		s.HandleLoads.Add(1)
		s.HandleBytes.Add(n)
	}
}

func (s *Stats) rangeCache(hit bool) {
	switch {
	case s == nil:
	case hit:
		s.RangeHits.Add(1)
	default:
		s.RangeMisses.Add(1)
	}
}

// Attrs returns the counts of the request as span attributes.
func (s *Stats) Attrs() []attribute.KeyValue {
	kv := s.snap().attrs()
	if s != nil && s.ManifestRead.Load() {
		kv = append(kv, attribute.Int64("manifest_bytes", s.ManifestBytes.Load()), attribute.Int64("manifest_packs", s.ManifestPacks.Load()))
	}
	if s != nil && s.HeldChecked.Load() > 0 {
		kv = append(kv, attribute.Bool("held", s.HeldAll.Load() > 0), attribute.Int64("held_checked", s.HeldChecked.Load()), attribute.Float64("held_ms", float64(s.HeldNanos.Load())/1e6))
	}
	return kv
}

func (s *Stats) heldCheck(n int, d time.Duration, all bool) {
	if s == nil {
		return
	}
	s.HeldChecked.Add(int64(n))
	s.HeldNanos.Add(int64(d))
	s.HeldAll.Store(map[bool]int64{true: 1}[all])
}

func (s *Stats) manifest(bytes, packs int64) {
	if s != nil {
		s.ManifestRead.Store(true)
		s.ManifestBytes.Store(bytes)
		s.ManifestPacks.Store(packs)
	}
}

type statSnap struct {
	objects, bytes, layers, reads, readBytes, hits, misses, indexReads, indexBytes, handleLoads, handleBytes int64
	prefetch, demand, miss, base, packs, probe, read, permit                                                 int64
}

func (s *Stats) snap() statSnap {
	if s == nil {
		return statSnap{}
	}
	prefetch, demand, miss, base := s.PrefetchReads.Load(), s.DemandReads.Load(), s.MissReads.Load(), s.BaseReads.Load()
	return statSnap{s.Objects.Load(), s.Bytes.Load(), s.Layers.Load(), prefetch + demand + miss + base, s.RangeBytes.Load(), s.RangeHits.Load(), s.RangeMisses.Load(), s.IndexReads.Load(), s.IndexBytes.Load(), s.HandleLoads.Load(), s.HandleBytes.Load(),
		prefetch, demand, miss, base, s.Packs.Load(), s.ProbeNanos.Load(), s.ReadNanos.Load(), s.PermitNanos.Load()}
}

func (a statSnap) attrs() []attribute.KeyValue {
	kv := []attribute.KeyValue{attribute.Int64("objects", a.objects), attribute.Int64("bytes", a.bytes), attribute.Int64("layers_probed", a.layers),
		attribute.Int64("range_reads", a.reads), attribute.Int64("range_read_bytes", a.readBytes),
		attribute.Int64("range_cache_hits", a.hits), attribute.Int64("range_cache_misses", a.misses),
		attribute.Int64("index_reads", a.indexReads), attribute.Int64("index_read_bytes", a.indexBytes),
		attribute.Int64("handle_loads", a.handleLoads), attribute.Int64("handle_load_bytes", a.handleBytes),
		attribute.Int64("prefetch_reads", a.prefetch), attribute.Int64("demand_reads", a.demand), attribute.Int64("miss_reads", a.miss),
		attribute.Int64("base_reads", a.base), attribute.Int64("probe_us", a.probe/1e3), attribute.Int64("read_us", a.read/1e3), attribute.Int64("permit_wait_us", a.permit/1e3)}
	if a.packs >= 0 {
		kv = append(kv, attribute.Int64("packs_touched", a.packs))
	}
	return kv
}

func (a statSnap) since(b statSnap) statSnap {
	return statSnap{a.objects - b.objects, a.bytes - b.bytes, a.layers - b.layers, a.reads - b.reads, a.readBytes - b.readBytes, a.hits - b.hits, a.misses - b.misses, a.indexReads - b.indexReads, a.indexBytes - b.indexBytes, a.handleLoads - b.handleLoads, a.handleBytes - b.handleBytes,
		a.prefetch - b.prefetch, a.demand - b.demand, a.miss - b.miss, a.base - b.base, -1, a.probe - b.probe, a.read - b.read, a.permit - b.permit}
}

func noSpan(error, ...attribute.KeyValue) {}

// StartSpan starts a child span of ctx. The function that it returns ends the span with err and attrs, and adds what the
// request of ctx read from the store meanwhile. Under a parent that is not recording, it starts nothing.
func StartSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, func(err error, attrs ...attribute.KeyValue)) {
	if parent := trace.SpanFromContext(ctx); parent.SpanContext().IsValid() && !parent.IsRecording() {
		return ctx, noSpan
	}
	return startSpan(ctx, name, trace.WithAttributes(attrs...))
}

// StartRootSpan is StartSpan for work that has no request, such as maintenance: the span is a root, so the sampling of
// a request that happens to run it does not drop it.
func StartRootSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, func(err error, attrs ...attribute.KeyValue)) {
	return startSpan(ctx, name, trace.WithNewRoot(), trace.WithAttributes(attrs...))
}

func startSpan(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, func(err error, attrs ...attribute.KeyValue)) {
	ctx, sp := tracer.Start(ctx, name, opts...)
	if !sp.IsRecording() {
		return ctx, noSpan
	}
	st := statsFrom(ctx)
	before := st.snap()
	return ctx, func(err error, attrs ...attribute.KeyValue) {
		if st != nil {
			sp.SetAttributes(st.snap().since(before).attrs()...)
		}
		sp.SetAttributes(attrs...)
		finishSpan(sp, err)
	}
}

// stageSpan starts a span of the drain with the tracer of the service. It records timing, status and the attributes that
// the caller gives, and the read counters of the request only when withStats is set: a stage that runs beside other
// work of the request would show reads that it did not make. The bool is false when no span records.
func (s *Service) stageSpan(ctx context.Context, name string, withStats bool, attrs ...attribute.KeyValue) (context.Context, func(err error, attrs ...attribute.KeyValue), bool) {
	if parent := trace.SpanFromContext(ctx); parent.SpanContext().IsValid() && !parent.IsRecording() {
		return ctx, noSpan, false
	}
	ctx, sp := s.slowTracer().Start(ctx, name, trace.WithAttributes(attrs...))
	if !sp.IsRecording() {
		return ctx, noSpan, false
	}
	var st *Stats
	if withStats {
		st = statsFrom(ctx)
	}
	before := st.snap()
	return ctx, func(err error, attrs ...attribute.KeyValue) {
		if st != nil {
			sp.SetAttributes(st.snap().since(before).attrs()...)
		}
		sp.SetAttributes(attrs...)
		finishSpan(sp, err)
	}, true
}

// Phases returns a function that ends a phase of the request of ctx: it records a child span named prefix and name
// that runs from the end of the last phase, with what the request read from the store meanwhile. It returns nil when
// the request is not traced.
func Phases(ctx context.Context, prefix string) func(name string) {
	if !trace.SpanFromContext(ctx).IsRecording() {
		return nil
	}
	st := statsFrom(ctx)
	last, before := time.Now(), st.snap()
	return func(name string) {
		now, cur := time.Now(), st.snap()
		_, sp := tracer.Start(ctx, prefix+name, trace.WithTimestamp(last))
		if st != nil {
			sp.SetAttributes(cur.since(before).attrs()...)
		}
		sp.End(trace.WithTimestamp(now))
		last, before = now, cur
	}
}

func finishSpan(sp trace.Span, err error) {
	if err != nil {
		sp.AddEvent("exception", trace.WithAttributes(attribute.String("exception.type", fmt.Sprintf("%T", err))))
		sp.SetStatus(codes.Error, "error")
	}
	sp.End()
}
