package transporttest

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/tel"
	"github.com/majorcontext/motte/internal/vfs/transport"
)

type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func runOperationStats(t *testing.T, newTransport func(t *testing.T) transport.Transport) {
	var logs syncBuffer
	w := NewWorkspace(t, baseLeaves)
	id := "transporttest-" + strings.ReplaceAll(t.Name(), "/", "-") + "-" + w.StateDir
	w.Telemetry = tel.Telemetry{Logger: slog.New(slog.NewJSONHandler(&logs, nil)), Corr: tel.Correlation{WorkspaceID: id}}
	att, err := newTransport(t).Attach(t.Context(), w)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = att.Detach(context.Background()) })
	v := viewOf(t, att)
	body, err := v.read("d/x")
	if err != nil || body != baseLeaves["d/x"] {
		t.Fatalf("read d/x = %q, %v", body, err)
	}
	if _, err := v.list("d"); err != nil {
		t.Fatalf("list d: %v", err)
	}
	if err := att.Detach(context.Background()); err != nil {
		t.Fatalf("detach: %v", err)
	}
	sum := map[string]float64{}
	records := 0
	for _, line := range strings.Split(logs.String(), "\n") {
		var r map[string]any
		if json.Unmarshal([]byte(line), &r) == nil && r["msg"] == "vfs.stats" && r["workspace_id"] == id {
			records++
			for k, x := range r {
				if n, ok := x.(float64); ok {
					sum[k] += n
				}
			}
		}
	}
	if records == 0 {
		t.Fatalf("the transport logged no vfs.stats record of the workspace: %q", logs.String())
	}
	for _, k := range []string{"lookup_count", "readdir_count", "read_count"} {
		if sum[k] < 1 {
			t.Errorf("%s = %v, want at least 1 after a read and a listing", k, sum[k])
		}
	}
	if sum["read_bytes"] < float64(len(baseLeaves["d/x"])) {
		t.Errorf("read_bytes = %v, want at least %d", sum["read_bytes"], len(baseLeaves["d/x"]))
	}
}
