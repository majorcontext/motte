package tel

import (
	"context"
	"log/slog"
	"math"
	"os"
	"runtime/metrics"
	"time"

	"go.majorcontext.com/motte/internal/clock"
)

const defaultHealthEvery = 60 * time.Second

// Health logs the vfs.health record of the daemon process: the signal to read when the Go runtime shows up in the hot
// path of a mount.
type Health struct {
	Logger *slog.Logger
	Node   string
	// Mounts returns the number of mounts the process serves.
	Mounts func() int
	// Tier2 returns the bytes in the node blob cache, and Tier2Evictions the segments and files that it removed.
	Tier2              func() int64
	Tier2Evictions     func() int64
	Tier2WriteFailures func() int64
	// LostServers, when set, returns the FUSE servers of the process that ended while their mount was in use.
	LostServers func() int64
	// LostVolumes, when set, returns the published volumes of the node that no process serves; the record has -1 when that is
	// not known.
	LostVolumes func() (int, error)
	// Spans, when set, returns the spans that the relay exported, dropped from a full queue and lost to a failed send.
	Spans func() (exported, dropped, failed int64)
	// LayerFills, when set, returns the prefetches of layers that read chunks, those that read as much in batches, and the
	// builds of chunks that were too large.
	LayerFills func() (chunks, batches, tooLarge int64)
	// Hist, when set, returns the figures of the history directories of the process.
	Hist  func() HistFigures
	Every time.Duration
	Clock clock.Clock

	prevPauses []uint64
}

// HistFigures are the figures of the history directories that vfs.health reports.
type HistFigures struct {
	Hits, Misses, BadObjects, BadPacks, FetchFailures, Bytes, Evictions, Requests, Unsupported int64
}

var healthMetrics = []string{"/sched/goroutines:goroutines", "/memory/classes/heap/objects:bytes", "/sched/pauses/total/gc:seconds"}

// Run writes a record every Every until ctx ends.
func (h *Health) Run(ctx context.Context) {
	every := h.Every
	if every <= 0 {
		every = defaultHealthEvery
	}
	clock.Or(h.Clock).TickerFunc(ctx, every, func() error { h.emit(ctx); return nil })
}

func (h *Health) emit(ctx context.Context) {
	samples := make([]metrics.Sample, len(healthMetrics))
	for i, n := range healthMetrics {
		samples[i].Name = n
	}
	metrics.Read(samples)
	args := []any{slog.String("node", h.Node), slog.Int("mounts", h.Mounts()), slog.Int("open_fds", openFDs()),
		slog.Int64("tier2_bytes", h.Tier2()), slog.Int64("tier2_evictions", h.evictions())}
	if h.Tier2WriteFailures != nil {
		args = append(args, slog.Int64("tier2_write_failures", h.Tier2WriteFailures()))
	}
	if h.LostServers != nil {
		args = append(args, slog.Int64("fuse_servers_lost", h.LostServers()))
	}
	if h.LostVolumes != nil {
		n, err := h.LostVolumes()
		if err != nil {
			n = -1
		}
		args = append(args, slog.Int("volumes_lost", n))
	}
	if h.Spans != nil {
		x, d, f := h.Spans()
		args = append(args, slog.Int64("spans_exported", x), slog.Int64("spans_dropped", d), slog.Int64("spans_failed", f))
	}
	if h.LayerFills != nil {
		c, b, l := h.LayerFills()
		args = append(args, slog.Int64("layer_fills_chunks", c), slog.Int64("layer_fills_batches", b), slog.Int64("layer_builds_too_large", l))
	}
	if h.Hist != nil {
		f := h.Hist()
		args = append(args, slog.Int64("hist_hits", f.Hits), slog.Int64("hist_misses", f.Misses), slog.Int64("hist_bad_objects", f.BadObjects),
			slog.Int64("hist_bad_packs", f.BadPacks), slog.Int64("hist_fetch_failures", f.FetchFailures), slog.Int64("hist_bytes", f.Bytes),
			slog.Int64("hist_evictions", f.Evictions), slog.Int64("hist_requests", f.Requests), slog.Int64("hist_unsupported", f.Unsupported))
	}
	if v := samples[0].Value; v.Kind() == metrics.KindUint64 {
		args = append(args, slog.Uint64("goroutines", v.Uint64()))
	}
	if v := samples[1].Value; v.Kind() == metrics.KindUint64 {
		args = append(args, slog.Uint64("heap_bytes", v.Uint64()))
	}
	if v := samples[2].Value; v.Kind() == metrics.KindFloat64Histogram {
		p99, longest, n := h.pauses(v.Float64Histogram())
		args = append(args, slog.Float64("gc_pause_p99_us", p99*1e6), slog.Float64("gc_pause_max_us", longest*1e6), slog.Uint64("gc_pauses", n))
	}
	h.logger().InfoContext(ctx, "vfs.health", args...)
}

func (h *Health) evictions() int64 {
	if h.Tier2Evictions == nil {
		return 0
	}
	return h.Tier2Evictions()
}

func (h *Health) logger() *slog.Logger {
	if h.Logger != nil {
		return h.Logger
	}
	return slog.New(slog.DiscardHandler)
}

// pauses gives the 99th percentile and the longest, in seconds, of the GC pauses since the last record, and their number.
// Both times are the upper bound of a bucket of the runtime, or the lower bound of its last bucket, which has no upper one.
func (h *Health) pauses(hist *metrics.Float64Histogram) (p99, longest float64, total uint64) {
	delta := make([]uint64, len(hist.Counts))
	for i, c := range hist.Counts {
		if i < len(h.prevPauses) {
			c -= h.prevPauses[i]
		}
		delta[i], total = c, total+c
	}
	h.prevPauses = append(h.prevPauses[:0], hist.Counts...)
	want := uint64(float64(total)*0.99 + 0.999999)
	var seen uint64
	for i, c := range delta {
		if c == 0 {
			continue
		}
		longest = hist.Buckets[i+1]
		if math.IsInf(longest, 1) {
			longest = hist.Buckets[i]
		}
		if seen += c; p99 == 0 && seen >= want {
			p99 = longest
		}
	}
	return p99, longest, total
}

func openFDs() int {
	ents, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return -1
	}
	return len(ents)
}
