package tel

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"math"
	"runtime"
	"runtime/metrics"
	"testing"
)

func TestHealthReportsTheFiguresOfTheHistoryDirectories(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	h := &Health{Logger: slog.New(slog.NewJSONHandler(&out, nil)), Mounts: func() int { return 1 }, Tier2: func() int64 { return 0 }, Tier2WriteFailures: func() int64 { return 8 }, LostServers: func() int64 { return 11 },
		LayerFills: func() (int64, int64, int64) { return 21, 22, 23 },
		Hist: func() HistFigures {
			return HistFigures{Hits: 1, Misses: 2, BadObjects: 3, BadPacks: 4, FetchFailures: 5, Bytes: 6, Evictions: 7, Requests: 9, Unsupported: 10}
		}}
	runtime.GC()
	h.emit(context.Background())
	var rec map[string]any
	if err := json.Unmarshal(out.Bytes(), &rec); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]float64{"layer_fills_chunks": 21, "layer_fills_batches": 22, "layer_builds_too_large": 23, "hist_hits": 1, "hist_misses": 2, "hist_bad_objects": 3, "hist_bad_packs": 4, "hist_fetch_failures": 5, "hist_bytes": 6, "hist_evictions": 7,
		"tier2_write_failures": 8, "fuse_servers_lost": 11, "hist_requests": 9, "hist_unsupported": 10} {
		if rec[k] != want {
			t.Errorf("%s = %v, want %v", k, rec[k], want)
		}
	}
	for _, k := range []string{"gc_pauses", "gc_pause_p99_us", "gc_pause_max_us"} {
		if v, _ := rec[k].(float64); v <= 0 {
			t.Errorf("%s = %v after a collection", k, rec[k])
		}
	}
}

// Catches a long pause that the percentile hides behind many short ones, and one that is reported again.
func TestThePausesOfAnIntervalShowTheLongest(t *testing.T) {
	t.Parallel()
	h, hist := &Health{}, &metrics.Float64Histogram{Counts: []uint64{200, 0, 1, 0}, Buckets: []float64{0, 1, 2, 60, math.Inf(1)}}
	if p99, longest, n := h.pauses(hist); p99 != 1 || longest != 60 || n != 201 {
		t.Errorf("p99 %v, longest %v, %d pauses", p99, longest, n)
	}
	hist.Counts = []uint64{201, 0, 1, 0}
	if p99, longest, n := h.pauses(hist); p99 != 1 || longest != 1 || n != 1 {
		t.Errorf("the next interval: p99 %v, longest %v, %d pauses", p99, longest, n)
	}
	hist.Counts = []uint64{201, 0, 1, 1}
	if _, longest, _ := h.pauses(hist); longest != 60 {
		t.Errorf("a pause in the last bucket: longest %v", longest)
	}
}
