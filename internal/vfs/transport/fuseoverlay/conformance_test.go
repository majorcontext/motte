//go:build linux

package fuseoverlay_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/transport"
	"go.majorcontext.com/motte/internal/vfs/transport/fuseoverlay"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
)

func TestTransportConformance(t *testing.T) {
	t.Parallel()
	requireFuse(t)
	transporttest.Run(t, func(*testing.T) transport.Transport { return faulty{fuseoverlay.New()} })
}

func TestTransportConformanceInTreeLower(t *testing.T) {
	t.Parallel()
	if runtime.GOARCH != "amd64" && runtime.GOARCH != "arm64" {
		t.Skip("the in-tree FUSE server needs amd64 or arm64")
	}
	requireFuse(t)
	transporttest.Run(t, func(*testing.T) transport.Transport { return leftoverLog{faulty{&fuseoverlay.Transport{Intree: true}}} })
}

// leftoverLog plants the node log that a crashed process leaves beside the lower mount point, so each publish of the suite
// must reuse it.
type leftoverLog struct{ faulty }

func (l leftoverLog) Attach(ctx context.Context, w transport.Workspace) (transport.Attachment, error) {
	if l.Validate(w) == nil {
		if err := os.MkdirAll(w.StateDir, 0o755); err != nil {
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(w.StateDir, "lower.nodes"), []byte("a log that a crash left"), 0o600); err != nil {
			return nil, err
		}
	}
	return l.faulty.Attach(ctx, w)
}

func requireFuse(t *testing.T) {
	t.Helper()
	if os.Geteuid() != 0 {
		transporttest.SkipOrFail(t, "MOTTE_TEST_REQUIRE_FUSE", "the test needs root")
	}
	if f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0); err != nil {
		transporttest.SkipOrFail(t, "MOTTE_TEST_REQUIRE_FUSE", "the test needs /dev/fuse: "+err.Error())
	} else {
		_ = f.Close()
	}
	if !hasCapSysAdmin() {
		transporttest.SkipOrFail(t, "MOTTE_TEST_REQUIRE_FUSE", "the test needs CAP_SYS_ADMIN")
	}
}

type faulty struct{ *fuseoverlay.Transport }

func (faulty) InvalidWorkspace(w transport.Workspace) transport.Workspace {
	w.StateDir = filepath.Join(filepath.Dir(w.StateDir), "bad,vol")
	return w
}

// FailDetach holds a file open in the view, so that the unmount answers EBUSY until the file closes.
func (faulty) FailDetach(t *testing.T, a transport.Attachment) func() {
	f, err := os.Open(filepath.Join(a.Path(), "a"))
	if err != nil {
		t.Fatal(err)
	}
	return func() { _ = f.Close() }
}

func hasCapSysAdmin() bool {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return false
	}
	for _, l := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(l, "CapEff:"); ok {
			n, err := strconv.ParseUint(strings.TrimSpace(v), 16, 64)
			return err == nil && n&(1<<unix.CAP_SYS_ADMIN) != 0
		}
	}
	return false
}
