//go:build linux

package fuseoverlay_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/transport/fuseoverlay"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
)

func TestTransportConformance(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		transporttest.SkipOrFail(t, "the test needs root")
	}
	if f, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0); err != nil {
		transporttest.SkipOrFail(t, "the test needs /dev/fuse: "+err.Error())
	} else {
		_ = f.Close()
	}
	if !hasCapSysAdmin() {
		transporttest.SkipOrFail(t, "the test needs CAP_SYS_ADMIN")
	}
	transporttest.Run(t, func(*testing.T) transport.Transport { return faulty{fuseoverlay.New()} })
}

type faulty struct{ *fuseoverlay.Transport }

// InvalidWorkspace names a state directory that overlayfs options cannot carry.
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
