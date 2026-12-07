package merged_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"log/slog"

	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/tel"
)

var (
	spans     = tracetest.NewInMemoryExporter()
	traceOnce sync.Once
	observed  atomic.Int64
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestOperationsOfTheMergedViewAreCountedAndTraced(t *testing.T) {
	t.Parallel()
	traceOnce.Do(func() { otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans))) })
	var logs lockedBuffer
	workspace := fmt.Sprintf("merged-observe-%d", observed.Add(1))
	telemetry := tel.Telemetry{Logger: slog.New(slog.NewJSONHandler(&logs, nil)), Corr: tel.Correlation{WorkspaceID: workspace}, SlowOp: time.Nanosecond}
	base := buildBaseWith(t, map[string]string{"d/f": "file body"}, nil, false, nil, telemetry)
	x := newFxOn(t, base)
	dir := x.walk("d")
	if _, err := x.fs.ReadDir(t.Context(), dir.Handle); err != nil {
		t.Fatal(err)
	}
	if _, _, err := x.fs.ReadDirSeq(t.Context(), dir.Handle); err != nil {
		t.Fatal(err)
	}
	e := x.walk("d/f")
	if got := x.read(e.Handle); got != "file body" {
		t.Fatalf("read = %q", got)
	}
	if _, err := x.fs.Lookup(t.Context(), merged.RootHandle, "missing"); !errors.Is(err, syscall.ENOENT) {
		t.Fatalf("lookup of a missing name = %v, want ENOENT", err)
	}
	base.Close()
	stats := statsOf(t, logs.String(), workspace)
	for field, want := range map[string]float64{"lookup_count": 4, "readdir_count": 2, "read_count": 1, "read_bytes": float64(len("file body"))} {
		if got, _ := stats[field].(float64); got != want {
			t.Errorf("vfs.stats has %s = %v, want %v", field, stats[field], want)
		}
	}
	if got, _ := stats["lookup_errors"].(string); got != "NO_SUCH_FILE_OR_DIRECTORY=1" {
		t.Errorf("vfs.stats has lookup_errors = %q, want NO_SUCH_FILE_OR_DIRECTORY=1", got)
	}
	ops := map[string]bool{}
	for _, s := range spans.GetSpans() {
		if s.Name != "vfs.slow_op" || !hasAttr(s.Attributes, "workspace_id", workspace) {
			continue
		}
		for _, kv := range s.Attributes {
			if kv.Key == "op" {
				ops[kv.Value.AsString()] = true
			}
		}
	}
	for _, op := range []string{"lookup", "read"} {
		if !ops[op] {
			t.Errorf("no vfs.slow_op span of the operation %s; spans carry %v", op, ops)
		}
	}
}

func hasAttr(attrs []attribute.KeyValue, key, value string) bool {
	for _, kv := range attrs {
		if string(kv.Key) == key && kv.Value.AsString() == value {
			return true
		}
	}
	return false
}

func statsOf(t *testing.T, logs, workspace string) map[string]any {
	t.Helper()
	for _, line := range strings.Split(logs, "\n") {
		var rec map[string]any
		if json.Unmarshal([]byte(line), &rec) == nil && rec["msg"] == "vfs.stats" && rec["workspace_id"] == workspace {
			return rec
		}
	}
	t.Fatalf("no vfs.stats record of %s in %q", workspace, logs)
	return nil
}
