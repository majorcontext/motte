package fskit

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"

	"github.com/majorcontext/motte/internal/vfs/transport"
)

// Mounter mounts the volume that the server serves. The system implementation runs mount(8) and unmount(2).
type Mounter interface {
	// Mount mounts the volume of url on dir and returns when the command ends.
	Mount(ctx context.Context, url, dir string) error
	Unmount(ctx context.Context, dir string) error
	// Mounted reports whether dir is the root of a mounted file system.
	Mounted(dir string) (bool, error)
}

type systemMounter struct{}

func (systemMounter) Mount(ctx context.Context, url, dir string) error {
	if runtime.GOOS != "darwin" {
		return transport.Wrap(transport.ErrPrecondition, "the FSKit transport mounts on macOS only")
	}
	out, err := exec.CommandContext(ctx, "mount", "-F", "-t", "motte", url, dir).CombinedOutput()
	if err != nil {
		return transport.Wrap(transport.ErrUnavailable, "mount %s on %s: %v: %s", url, dir, err, bytes.TrimSpace(out))
	}
	return nil
}

func (systemMounter) Unmount(_ context.Context, dir string) error { return syscall.Unmount(dir, 0) }

func (systemMounter) Mounted(dir string) (bool, error) {
	var in, up syscall.Stat_t
	if err := syscall.Stat(dir, &in); err != nil {
		return false, err
	}
	if err := syscall.Stat(filepath.Dir(dir), &up); err != nil {
		return false, err
	}
	return in.Dev != up.Dev, nil
}

func readable(dir string) bool {
	_, err := os.ReadDir(dir)
	return err == nil
}
