package baseline

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/majorcontext/motte/internal/bucket/mem"
	"github.com/majorcontext/tools/testcount"
)

func TestFirstByteLatencyHitsTheThreeQuantilesOfTheModel(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		u    float64
		want time.Duration
	}{{0.5, latencyP50}, {0.95, latencyP95}, {0.99, latencyP99}} {
		if got := firstByte(c.u); got < c.want-time.Microsecond || got > c.want+time.Microsecond {
			t.Errorf("first byte at quantile %v = %v, want %v", c.u, got, c.want)
		}
	}
	if got := firstByte(0.999999999); got != latencyCap {
		t.Errorf("first byte in the far tail = %v, want the cap %v", got, latencyCap)
	}
	prev := time.Duration(0)
	for u := 0.001; u < 1; u += 0.001 {
		if got := firstByte(u); got < prev {
			t.Fatalf("first byte falls from %v to %v at quantile %v", prev, got, u)
		} else {
			prev = got
		}
	}
}

func TestPercentileTakesTheNearestRank(t *testing.T) {
	t.Parallel()
	var ds []time.Duration
	for i := 1; i <= 100; i++ {
		ds = append(ds, time.Duration(i)*time.Millisecond)
	}
	for p, want := range map[float64]time.Duration{0.5: 50 * time.Millisecond, 0.95: 95 * time.Millisecond, 0.99: 99 * time.Millisecond, 1: 100 * time.Millisecond} {
		if got := percentile(ds, p); got != want {
			t.Errorf("percentile %v = %v, want %v", p, got, want)
		}
	}
	if got := percentile(nil, 0.5); got != 0 {
		t.Errorf("percentile of no samples = %v, want 0", got)
	}
}

func TestLatencyBucketWaitsTheDrawnTimeAndHoldsAtMostSixtyFourReads(t *testing.T) {
	t.Parallel()
	inner := mem.New()
	if _, err := inner.Create(context.Background(), "k", make([]byte, 10_000_000)); err != nil {
		t.Fatal(err)
	}
	var inflight, peak atomic.Int64
	var waited atomic.Int64
	release := make(chan struct{})
	sleep := func(ctx context.Context, d time.Duration) error {
		n := inflight.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		waited.Store(int64(d))
		<-release
		inflight.Add(-1)
		return nil
	}
	b := newLatencyBucket(inner, 7, sleep)
	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := b.GetRange(context.Background(), "k", 0, 1); err != nil {
				t.Error(err)
			}
		}()
	}
	for inflight.Load() < latencyMaxGets {
		time.Sleep(time.Millisecond) //lint:allow wallclock waits for goroutines that block in the fake sleeper
	}
	close(release)
	wg.Wait()
	if peak.Load() != latencyMaxGets {
		t.Errorf("reads in flight peaked at %d, want %d", peak.Load(), latencyMaxGets)
	}
	if _, err := b.Get(context.Background(), "k"); err != nil {
		t.Fatal(err)
	}
	if d := time.Duration(waited.Load()); d < 100*time.Millisecond {
		t.Errorf("a read of 10 MB waited %v, want at least the 100 ms of transfer at 100 MB/s", d)
	}
}

func countedListen(t *testing.T) func(http.Handler) *httptest.Server {
	return func(h http.Handler) *httptest.Server {
		testcount.Add(t, testcount.Servers)
		return httptest.NewServer(h)
	}
}

func TestBacklogThatMaintenanceDoesNotClearInTimeIsAnErrorNotASample(t *testing.T) {
	t.Parallel()
	never := 0
	f := baselineFlags{seed: 3, smallPushes: 6, listen: countedListen(t), backlogWait: 50 * time.Millisecond, backlogTarget: &never}
	m, err := backlogRep(context.Background(), f, 0)
	if err == nil || !strings.Contains(err.Error(), "maintenance left") {
		t.Errorf("backlogRep = %+v, %v; want an error that names the packs that maintenance left", m, err)
	}
}

func TestBacklogOfARunCancelledWhileMaintenanceWorksIsAnErrorNotASample(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	never := 0
	var started atomic.Int32
	count := countedListen(t)
	f := baselineFlags{seed: 3, smallPushes: 6, backlogTarget: &never, listen: func(h http.Handler) *httptest.Server {
		if started.Add(1) == 2 {
			cancel()
		}
		return count(h)
	}}
	m, err := backlogRep(ctx, f, 0)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("backlogRep = %+v, %v; want the error of the cancelled context", m, err)
	}
}

func recordTiny(t *testing.T, names ...string) baselineReport { return recordTinyReps(t, 2, names...) }

func recordTinyReps(t *testing.T, reps int, names ...string) baselineReport {
	t.Helper()
	blob := 17
	if !slices.Contains(names, "large_blob_stream") {
		blob = 0
	}
	f := baselineFlags{seed: 3, dirs: 3, perDir: 6, commits: 12, reps: reps, fastReps: reps, blobMiB: blob, smallPushes: 3, ballast: 3, scenarios: names, listen: countedListen(t), maintainEvery: 100 * time.Millisecond}
	rep, err := measureBaseline(context.Background(), f, scenarios())
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Scenarios) != len(names) || rep.Corpus.Files != 18 || rep.Corpus.Commits != 12 {
		t.Fatalf("report = %d scenarios, corpus %+v", len(rep.Scenarios), rep.Corpus)
	}
	for _, s := range rep.Scenarios {
		if s.Reps != reps || s.P50Ms <= 0 || s.P50Ms > s.P95Ms || s.P95Ms > s.P99Ms || s.Allocs <= 0 || s.PeakRSSMiB <= 0 {
			t.Errorf("scenario %s = %+v, want %d reps with ordered percentiles, allocations and a peak RSS", s.Name, s, reps)
		}
	}
	return rep
}

func TestBaselineRecordsTheReadScenariosOnATinyCorpus(t *testing.T) {
	t.Parallel()
	rep := recordTiny(t, "cold_object_read", "warm_object_read", "large_blob_stream", "cold_mount", "history_resume")
	raw, err := json.Marshal(rep)
	if err != nil {
		t.Fatal(err)
	}
	var back map[string]any
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"schema", "seed", "latency", "corpus", "scenarios", "go_version", "workload_version", "revision", "config"} {
		if _, ok := back[k]; !ok {
			t.Errorf("report has no field %q", k)
		}
	}
}

func TestBaselineRecordsTheWriteAndLandScenariosOnATinyCorpus(t *testing.T) {
	t.Parallel()
	recordTiny(t, "incremental_snapshot", "batched_lands")
}

func TestBaselineRecordsTheMaintenanceScenariosOnATinyCorpus(t *testing.T) {
	t.Parallel()
	recordTiny(t, "compaction_backlog")
}

func TestBaselineRecordsTheDeleteScenarioOnATinyCorpus(t *testing.T) {
	t.Parallel()
	recordTinyReps(t, 1, "repo_delete")
}

func TestBaselineRecordsTheDeleteScenarioInASharedBucketOnATinyCorpus(t *testing.T) {
	t.Parallel()
	recordTinyReps(t, 1, "repo_delete_shared_bucket")
}
