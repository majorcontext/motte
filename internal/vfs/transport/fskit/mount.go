package fskit

import (
	"bytes"
	"context"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"

	"github.com/majorcontext/motte/internal/vfs/transport"
)

// Mounter mounts the volume that the server serves. The system implementation runs mount(8) and unmount(2), reads
// the mount table, and reads the directory in a goroutine that ctx can leave.
type Mounter interface {
	Mount(ctx context.Context, url, dir string) error
	Unmount(ctx context.Context, dir string) error
	// Mounted reports from the mount table whether a file system is mounted on dir.
	Mounted(dir string) (bool, error)
	Readable(ctx context.Context, dir string) error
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

func (systemMounter) Unmount(ctx context.Context, dir string) error {
	return within(ctx, func() error { return syscall.Unmount(dir, 0) })
}

func (systemMounter) Mounted(dir string) (bool, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return false, err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(abs))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	table, err := mountTable()
	return table[filepath.Join(parent, filepath.Base(abs))], err
}

func (systemMounter) Readable(ctx context.Context, dir string) error {
	return within(ctx, func() error { _, err := os.ReadDir(dir); return err })
}

// within runs call in a goroutine and returns its result, or the error of ctx when ctx ends first. A call that
// never returns keeps its goroutine and holds nothing else.
func within(ctx context.Context, call func() error) error {
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
