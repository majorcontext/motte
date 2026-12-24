package tel

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"
)

func TestHealthReportsTheFiguresOfTheHistoryDirectories(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	h := &Health{Logger: slog.New(slog.NewJSONHandler(&out, nil)), Mounts: func() int { return 1 }, Tier2: func() int64 { return 0 }, Tier2WriteFailures: func() int64 { return 8 }, LostServers: func() int64 { return 11 },
		Hist: func() HistFigures {
			return HistFigures{Hits: 1, Misses: 2, BadObjects: 3, BadPacks: 4, FetchFailures: 5, Bytes: 6, Evictions: 7, Requests: 9, Unsupported: 10}
		}}
	h.emit(context.Background())
	var rec map[string]any
	if err := json.Unmarshal(out.Bytes(), &rec); err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]float64{"hist_hits": 1, "hist_misses": 2, "hist_bad_objects": 3, "hist_bad_packs": 4, "hist_fetch_failures": 5, "hist_bytes": 6, "hist_evictions": 7,
		"tier2_write_failures": 8, "fuse_servers_lost": 11, "hist_requests": 9, "hist_unsupported": 10} {
		if rec[k] != want {
			t.Errorf("%s = %v, want %v", k, rec[k], want)
		}
	}
}
