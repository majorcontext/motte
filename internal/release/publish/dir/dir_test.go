package dir

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"go.majorcontext.com/motte/internal/release/publish"
	"go.majorcontext.com/motte/internal/release/publish/publishtest"
)

func TestConformance(t *testing.T) {
	t.Parallel()
	publishtest.Run(t, func(t *testing.T) (publish.Publisher, func() map[string]string) {
		to := filepath.Join(t.TempDir(), "out")
		return Publisher{To: to}, func() map[string]string {
			got := map[string]string{}
			entries, _ := os.ReadDir(to)
			for _, e := range entries {
				data, _ := os.ReadFile(filepath.Join(to, e.Name()))
				got[e.Name()] = string(data)
			}
			return got
		}
	})
}

func TestPublishesOfOneFileAtOnceLeaveOnlyTheWholeFile(t *testing.T) {
	t.Parallel()
	to, file, want := t.TempDir(), filepath.Join(t.TempDir(), "jj"), strings.Repeat("one", 1<<20)
	if err := os.WriteFile(file, []byte(want), 0o644); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := (Publisher{To: to}).Publish("", []string{file}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	entries, err := os.ReadDir(to)
	if err != nil || len(entries) != 1 {
		t.Errorf("the directory holds %v, %v, want only jj", entries, err)
	}
	if got, err := os.ReadFile(filepath.Join(to, "jj")); err != nil || string(got) != want {
		t.Errorf("published %d bytes, %v, want %d", len(got), err, len(want))
	}
}
