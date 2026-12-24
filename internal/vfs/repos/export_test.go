//go:build linux

package repos

import (
	"context"

	"github.com/hanwen/go-fuse/v2/fuse"
)

// Export takes the state of a drained file system, as Mount.Export does without a kernel.
func (f *FS) Export(ctx context.Context, raw fuse.RawFileSystem) ([]byte, error) {
	f.setMoving(true)
	return raw.(*rawFS).MoveState(ctx, fuse.Profile{})
}

func (f *FS) Rollback() { f.setMoving(false) }

func (f *FS) Settle(ctx context.Context) error { return f.settle(ctx) }

func Restore(ctx context.Context, cfg Config, state []byte) (*FS, fuse.RawFileSystem, error) {
	f := New(cfg)
	r := newRaw(f)
	_, err := r.restore(ctx, state)
	return f, r, err
}
