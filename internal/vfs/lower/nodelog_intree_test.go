//go:build linux && (amd64 || arm64)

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
