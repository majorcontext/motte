package transporttest

import (
	"bytes"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/tel"
)

type logSink struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *logSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *logSink) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func capturedTelemetry(t *testing.T) tel.Telemetry {
	t.Helper()
	sink := &logSink{}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("log of the lower view of this test:\n%s", sink)
		}
	})
	return tel.Telemetry{Logger: slog.New(slog.NewTextHandler(sink, &slog.HandlerOptions{Level: slog.LevelDebug}))}
}

func dumpMountState(t *testing.T, dirs ...string) {
	t.Helper()
	b, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return
	}
	var out []string
	for _, l := range strings.Split(string(b), "\n") {
		for _, d := range dirs {
			if strings.Contains(l, d) {
				out = append(out, l)
				break
			}
		}
	}
	t.Logf("mounts of this test:\n%s", strings.Join(out, "\n"))
}
