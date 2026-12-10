//go:build linux && (amd64 || arm64)

package fuse

import (
	"context"
	"errors"
	"testing"

	"golang.org/x/sys/unix"
)

func TestADrainThatCannotWatchTheConnectionLeavesTheServerServing(t *testing.T) {
	t.Parallel()
	p, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_SEQPACKET|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(p[0])
	unix.SetNonblock(p[1], true)
	ms, err := newServerOn(NewDefaultRawFileSystem(), p[1], nil)
	if err != nil {
		t.Fatal(err)
	}
	boom := errors.New("no descriptors")
	ms.resume.state, ms.resume.makePipe = rsRunning, func([]int) error { return boom }
	if _, err := ms.Quiesce(context.Background()); !errors.Is(err, boom) || ms.resume.state != rsRunning {
		t.Fatalf("a drain without a watcher gave %v in state %d, want the error and a running server", err, ms.resume.state)
	}
}
