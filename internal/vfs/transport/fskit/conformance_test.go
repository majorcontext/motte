package fskit_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/merged"
	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/transport/fskit"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

// conformant gives each attachment a workspace name of its own, because the volumes of one URL cannot mount twice.
type conformant struct {
	*fskit.Transport
	disk *faultDisk
	n    *atomic.Int32
}

func (c conformant) Attach(ctx context.Context, w transport.Workspace) (transport.Attachment, error) {
	if filepath.Base(w.StateDir) == "vol" {
		w.StateDir = filepath.Join(filepath.Dir(w.StateDir), fmt.Sprintf("ws%d-%d", os.Getpid(), c.n.Add(1)))
	}
	return c.Transport.Attach(ctx, w)
}

func (c conformant) FailDetach(t *testing.T, a transport.Attachment) func() {
	c.disk.failAt.Store(c.disk.syncs.Load() + 2)
	t.Cleanup(func() {
		if out, err := exec.Command("umount", a.Path()).CombinedOutput(); err != nil {
			t.Errorf("umount of the attachment that a failed Detach left served: %v: %s", err, out)
		}
	})
	return nil
}

func (conformant) InvalidWorkspace(w transport.Workspace) transport.Workspace {
	w.StateDir = filepath.Join(filepath.Dir(w.StateDir), "has space")
	return w
}

// TestTransportConformance needs the signed MotteFS module, enabled in System Settings, and the group container
// directory of the module in MOTTE_TEST_FSKIT_GROUP. MOTTE_TEST_REQUIRE_FSKIT=1 makes a missing prerequisite fail.
func TestTransportConformance(t *testing.T) {
	t.Parallel()
	const env = "MOTTE_TEST_REQUIRE_FSKIT"
	if runtime.GOOS != "darwin" {
		transporttest.SkipOrFail(t, env, "the test needs macOS")
	}
	out, _ := exec.Command("pluginkit", "-mAv", "-p", "com.apple.fskit.fsmodule").Output()
	if !strings.Contains(string(out), "MotteFS") {
		transporttest.SkipOrFail(t, env, "pluginkit does not list the MotteFS extension")
	}
	group := os.Getenv("MOTTE_TEST_FSKIT_GROUP")
	if group == "" {
		transporttest.SkipOrFail(t, env, "MOTTE_TEST_FSKIT_GROUP names no group container directory")
	}
	n := new(atomic.Int32)
	transporttest.Run(t, func(*testing.T) transport.Transport {
		d := &faultDisk{Disk: upperstore.OSDisk{}}
		return conformant{fskit.New(fskit.Options{GroupDir: group, Merged: merged.Options{Disk: d}}), d, n}
	})
}
