package gitinterop

import (
	"crypto/rand"
	"encoding/hex"
	"strings"
	"sync"
	"testing"

	"github.com/majorcontext/motte/internal/server/servertest"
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

// tracedClone is a clone whose requests all carry a trace of its own, g.Trace, so that cases on other backends that run
// at the same time do not share the spans.
func tracedClone(g *servertest.GitEnv, token string) string {
	traceInMemory()
	var id [16]byte
	_, _ = rand.Read(id[:])
	g.Trace = hex.EncodeToString(id[:])
	return g.Clone(token, "-c", "http.extraHeader=traceparent: 00-"+g.Trace+"-00f067aa0ba902b7-01")
}

// checkFetchSpans fails the test unless the fetches of the trace traceID recorded each phase with counts.
func checkFetchSpans(t *testing.T, traceID string) {
	t.Helper()
	serves := map[string]bool{}
	phases := map[string]string{}
	var objects, misses int64
	for _, s := range spans.GetSpans() {
		if s.SpanContext.TraceID().String() != traceID {
			continue
		}
		if strings.HasPrefix(s.Name, "vcs.serve.") {
			serves[s.SpanContext.SpanID().String()] = true
		}
		phases[s.Name] = s.Parent.SpanID().String()
		for _, kv := range s.Attributes {
			switch kv.Key {
			case "objects":
				objects += kv.Value.AsInt64()
			case "range_cache_misses":
				misses += kv.Value.AsInt64()
			}
		}
	}
	for _, phase := range []string{"has_wants", "has_haves", "commit_walk", "edge_trees", "tree_walk", "pack_write"} {
		if parent, ok := phases["vcs.fetch."+phase]; !ok || !serves[parent] {
			t.Errorf("phase %s: recorded %v, parent %s, want a child of a serve span", phase, ok, parent)
		}
	}
	if objects == 0 || misses == 0 {
		t.Errorf("the spans of a clone count %d objects and %d range cache misses, want both above 0", objects, misses)
	}
}
