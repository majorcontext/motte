//go:build linux

package fuseoverlay_test

import (
	"os"
	"testing"

	"github.com/majorcontext/motte/internal/vfs/transport"
	"github.com/majorcontext/motte/internal/vfs/transport/fuseoverlay"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
)

func TestTransportConformance(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		transporttest.SkipOrFail(t, "the test needs root, /dev/fuse and mount(2)")
	}
	transporttest.Run(t, func(*testing.T) transport.Transport { return fuseoverlay.New() })
}
