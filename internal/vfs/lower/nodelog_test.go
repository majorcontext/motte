//go:build linux

package lower

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/vfs/nodeid"
)

func nodeLogVFS(t *testing.T, path string) *VFS {
	t.Helper()
	rt := newRawTree(t)
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), NodeLog: path})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	return v
}

func TestALockedNodeLogIsRefusedBeforeAnyMountAndKept(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "nodes.log")
	_, closeOwner, err := nodeLogVFS(t, path).newRaw(time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(closeOwner)
	before, _ := os.ReadFile(path)
	if _, err := nodeLogVFS(t, path).MountIntree(t.Context(), filepath.Join(t.TempDir(), "no", "mnt"), MountOpts{}); !errors.Is(err, nodeid.ErrLogHeld) {
		t.Fatalf("MountIntree on a locked log = %v, want ErrLogHeld", err)
	}
	if after, _ := os.ReadFile(path); !bytes.Equal(before, after) {
		t.Fatal("the locked log changed")
	}
}

func TestAnUnlockedNodeLogIsStaleAndReplaced(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "nodes.log")
	if err := os.WriteFile(path, bytes.Repeat([]byte("old"), 1000), 0o600); err != nil {
		t.Fatal(err)
	}
	v := nodeLogVFS(t, path)
	if _, _, err := v.newRaw(time.Hour); err != nil {
		t.Fatalf("newRaw on a stale log = %v", err)
	}
	if v.NodeLogFile() == nil {
		t.Fatal("the bridge holds no log file")
	}
	b, _ := os.ReadFile(path)
	if _, _, err := nodeid.Replay(b); err != nil {
		t.Fatalf("the replaced log does not replay: %v", err)
	}
}
