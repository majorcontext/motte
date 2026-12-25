package landroutes_test

import (
	"sync"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

var (
	spans     = tracetest.NewInMemoryExporter()
	traceOnce sync.Once
)

func traceInMemory() {
	traceOnce.Do(func() { otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans))) })
}

// checkLandSpans fails the test unless the lands so far recorded their queue, merge, write and swap spans.
func checkLandSpans(t *testing.T) {
	t.Helper()
	{
		got := map[string]bool{}
		counted := false
		for _, s := range spans.GetSpans() {
			got[s.Name] = true
			for _, kv := range s.Attributes {
				counted = counted || s.Name == "vcs.land.merge" && kv.Key == "range_cache_misses"
			}
		}
		if !counted {
			t.Error("no merge span carries the counts of its reads")
		}
		for _, want := range []string{"vcs.land.enqueue", "vcs.land.wait", "vcs.land.batch", "vcs.land.merge", "vcs.land.write", "vcs.land.swap"} {
			if !got[want] {
				t.Errorf("no span %s", want)
			}
		}
	}
}
