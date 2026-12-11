package merged

import (
	"context"
	"errors"
	"io"
	"sync"
	"syscall"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/upperstore"
)

// baseSource serves base blobs to the upper store by their origin path. A blob opens on its first read, so a
// record that only names an origin (a chmod, a rename) fetches nothing.
type baseSource struct{ v *lower.VFS }

func (b baseSource) Blob(origin string) (upperstore.Blob, error) {
	n, err := b.v.BaseResolve(context.Background(), origin)
	if err != nil {
		return nil, err
	}
	if n.Dir() {
		return nil, errors.New("merged: the origin is a directory")
	}
	return &lazyBlob{v: b.v, n: n}, nil
}

type lazyBlob struct {
	v    *lower.VFS
	n    lower.BaseNode
	once sync.Once
	f    *lower.BaseFile
	err  error
}

func (b *lazyBlob) Size() int64 { return b.n.Size() }

func (b *lazyBlob) ReadAt(p []byte, off int64) (int, error) {
	b.once.Do(func() { b.f, b.err = b.v.BaseOpen(context.Background(), b.n) })
	if b.err != nil {
		return 0, b.err
	}
	return b.f.ReadAt(p, off)
}

func (b *lazyBlob) Close() error {
	if b.f != nil {
		return b.f.Close()
	}
	return nil
}

// warm fetches the base blob that a write or a size change would copy up, before any lock is taken, so the
// copy reads a local file. The cache checks the size and the hash of the blob when it fetches. A blob over the
// size limit is refused here, before any record.
func (f *FS) warm(ctx context.Context, n *node) error {
	if n.kind != KindFile {
		return nil
	}
	bn := n.base
	if u := n.unode.Load(); u != 0 {
		a, err := f.st.GetAttr(u)
		if err != nil {
			return errno(err)
		}
		if a.Origin == "" || a.Copied {
			return nil
		}
		if bn, err = f.v.BaseResolve(ctx, a.Origin); err != nil {
			return errnoIn(ctx, err)
		}
	}
	if bn.Size() > MaxFileSize {
		return syscall.EFBIG
	}
	bf, err := f.v.BaseOpen(ctx, bn)
	if err != nil {
		return errnoIn(ctx, err)
	}
	return bf.Close()
}

// Open checks that a handle names a file that a caller can read or write.
func (f *FS) Open(ctx context.Context, h Handle, flags int) (err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpOpen)
	defer func() { op.End(err, 0) }()
	n, err := f.node(h)
	if err != nil {
		return err
	}
	if n.kind == KindDir {
		return syscall.EISDIR
	}
	return nil
}

// Close ends the use of an open handle. The handle stays until Forget.
func (f *FS) Close(h Handle) error {
	_, err := f.node(h)
	return err
}

// Read returns up to n bytes at off. It returns fewer only at the end of the file.
func (f *FS) Read(ctx context.Context, h Handle, off int64, n int) (res []byte, err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpRead)
	defer func() { op.End(err, int64(len(res))) }()
	nd, err := f.node(h)
	if err != nil {
		return nil, err
	}
	switch {
	case nd.kind == KindDir:
		return nil, syscall.EISDIR
	case nd.kind != KindFile || off < 0 || n < 0:
		return nil, syscall.EINVAL
	}
	if u := nd.unode.Load(); u != 0 {
		b, err := f.st.Read(u, off, n)
		return b, errno(err)
	}
	if off >= nd.base.Size() {
		return []byte{}, nil
	}
	bf, err := f.v.BaseOpen(ctx, nd.base)
	if err != nil {
		return nil, errnoIn(ctx, err)
	}
	defer bf.Close()
	buf := make([]byte, min(int64(n), nd.base.Size()-off))
	got, err := bf.ReadAt(buf, off)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, errno(err)
	}
	return buf[:got], nil
}

// Write stores p at off and returns len(p). A file of the base copies up in the same operation.
func (f *FS) Write(ctx context.Context, h Handle, off int64, p []byte) (res int, err error) {
	ctx, op := f.v.BeginOp(ctx, lower.OpWrite)
	defer func() { op.End(err, int64(res)) }()
	n, err := f.node(h)
	if err != nil {
		return 0, err
	}
	switch {
	case n.kind == KindDir:
		return 0, syscall.EISDIR
	case n.kind != KindFile || off < 0:
		return 0, syscall.EINVAL
	case off+int64(len(p)) > MaxFileSize || off > MaxFileSize:
		return 0, syscall.EFBIG
	}
	defer f.mutating()()
	if err := f.warm(ctx, n); err != nil {
		return 0, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	err = f.promoted([]*node{n}, func(tx *upperstore.Tx, ref func(*node) uint64) error {
		return tx.Write(ref(n), off, p)
	})
	if err != nil {
		return 0, err
	}
	return len(p), nil
}
