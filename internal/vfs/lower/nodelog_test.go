//go:build linux

package lower

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestAnExistingNodeLogIsRefusedAndKept(t *testing.T) {
	t.Parallel()
	rt := newRawTree(t)
	path := filepath.Join(t.TempDir(), "nodes.log")
	if err := os.WriteFile(path, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), NodeLog: path})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	if _, _, err := v.newRaw(time.Hour); err == nil {
		t.Fatal("a raw bridge replaced an existing node log")
	}
	if b, _ := os.ReadFile(path); string(b) != "old" {
		t.Fatalf("the existing log now holds %q", b)
	}
}
