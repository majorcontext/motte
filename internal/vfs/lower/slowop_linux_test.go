package lower

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"go.majorcontext.com/motte/internal/clock"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

var storeCall = trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}})

// hookedBodies calls wait with the bytes of a batch while the store call runs.
type hookedBodies struct {
	bodies
	wait func(n int)
}

func (s hookedBodies) Blobs(ctx context.Context, shas []gitpack.SHA) ([][]byte, error) {
	defer tel.OpTraceFrom(ctx).StartStore(storeCall)()
	out, err := s.bodies.Blobs(ctx, shas)
	s.wait(len(bytes.Join(out, nil)))
	return out, err
}

// TestTheSlowestOpenOfAnIntervalAlwaysHasASpan: a span limit that the first slow operations use up must not hide the
// one open that explains the worst latency of the interval, nor where its time went.
func TestTheSlowestOpenOfAnIntervalAlwaysHasASpan(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var logs bytes.Buffer
		exp := tracetest.NewInMemoryExporter()
		telemetry := tel.Telemetry{Logger: slog.New(slog.NewJSONHandler(&logs, nil)), StatsEvery: time.Hour,
			Tracer: sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)).Tracer("t")}
		st := hookedBodies{bodies{m: map[gitpack.SHA][]byte{}}, func(n int) { time.Sleep(time.Duration(n) * time.Second) }}
		var es []store.Entry
		for i := range slowSpansPerInterval + 3 {
			size := 3 + map[int]int{slowSpansPerInterval: 1, slowSpansPerInterval + 1: 2}[i]
			body := fmt.Sprintf("%0*d", size, i)
			e := blobEntry("f"+body, body)
			st.m[e.SHA], es = []byte(body), append(es, e)
		}
		c := store.NewCache(st, t.TempDir())
		c.PrefetchN, c.Pipeline = 1, 0
		root := gitpack.Hash(gitpack.Tree, store.EncodeTree(es))
		putTree(c, store.NewTree(root, es))
		v, err := New(t.Context(), Config{Store: st, Cache: c, Tree: root, TreeTime: time.Unix(1, 0), Telemetry: telemetry})
		if err != nil {
			t.Fatal(err)
		}
		exp.Reset()
		b := newRawFS(v, time.Hour, nil)
		for _, e := range es {
			var out fuse.EntryOut
			if st := b.Lookup(nil, &fuse.InHeader{NodeId: 1}, e.Name, &out); st != fuse.OK {
				t.Fatal(st)
			}
			if st := b.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: out.NodeId}}, &fuse.OpenOut{}); st != fuse.OK {
				t.Fatal(st)
			}
		}
		v.Close()
		spans := exp.GetSpans()
		if len(spans) != slowSpansPerInterval+1 {
			t.Fatalf("%d opens gave %d spans, want %d and the slowest", len(es), len(spans), slowSpansPerInterval)
		}
		got := map[string]any{}
		for _, a := range spans[slowSpansPerInterval].Attributes {
			got[string(a.Key)] = a.Value.AsInterface()
		}
		if got["kept_slowest"] != true || got["duration_us"] != int64(5e6) || got["store_wait_us"] != int64(5e6) {
			t.Errorf("the last span has %v, want the open of 5s with its store call", got)
		}
		if l := spans[slowSpansPerInterval].Links; len(l) != 1 || !l[0].SpanContext.Equal(storeCall) {
			t.Errorf("the last span has the links %v, want its store call", l)
		}
		if !strings.Contains(logs.String(), `"slow_spans_dropped":2,`) {
			t.Errorf("want 2 dropped spans in %s", logs.String())
		}
	})
}

// TestADropIsLoggedInAnIntervalWithoutACompletedOperation: an operation that is counted just before the end of an
// interval can ask for its span just after it.
func TestADropIsLoggedInAnIntervalWithoutACompletedOperation(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	v := &VFS{c: store.NewCache(nil, t.TempDir()), tel: tel.Telemetry{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}}
	v.calls = tel.NewCallStats(clock.Or(nil))
	for range slowSpansPerInterval + 1 {
		v.ms.slow.admit(&slowOp{op: opRead})
	}
	v.emitStats(false)
	if !strings.Contains(logs.String(), `"slow_spans_dropped":1,`) {
		t.Errorf("want 1 dropped span in %q", logs.String())
	}
}

// slowLog calls wait while it writes the stats record of an interval, but not for the last one.
type slowLog struct {
	slog.Handler
	wait func()
}

func (l slowLog) Handle(_ context.Context, r slog.Record) error {
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == "final" && !a.Value.Bool() {
			l.wait()
		}
		return true
	})
	return nil
}

// TestCloseWaitsForTheSpanOfTheIntervalThatEnds: the process stops its span export after Close, so a span that goes out
// later is lost.
func TestCloseWaitsForTheSpanOfTheIntervalThatEnds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		exp := tracetest.NewInMemoryExporter()
		c, root := store.NewCache(nil, t.TempDir()), store.NewTree(gitpack.Hash(gitpack.Tree, nil), nil)
		putTree(c, root)
		v, err := New(t.Context(), Config{Cache: c, Tree: root.SHA, TreeTime: time.Unix(1, 0), Telemetry: tel.Telemetry{
			Logger: slog.New(slowLog{slog.NewJSONHandler(io.Discard, nil), func() { time.Sleep(time.Minute) }}), StatsEvery: time.Hour, Tracer: sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)).Tracer("t")}})
		if err != nil {
			t.Fatal(err)
		}
		exp.Reset()
		for range slowSpansPerInterval + 1 {
			v.ms.slow.admit(&slowOp{op: opRead})
		}
		v.ms.slow.admit(&slowOp{op: opOpen, took: time.Second})
		time.Sleep(time.Hour + time.Second)
		v.Close()
		if n := len(exp.GetSpans()); n != 1 {
			t.Errorf("after Close %d spans are out, want the slowest open", n)
		}
	})
}
