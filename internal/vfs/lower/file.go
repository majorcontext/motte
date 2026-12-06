//go:build linux

package lower

import (
	"context"
	"errors"
	"io"
	"syscall"

	"github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"

	"github.com/majorcontext/motte/internal/vfs/store"
)

func readSize(r fuse.ReadResult) int64 {
	if r == nil {
		return 0
	}
	return int64(r.Size())
}

func (n *Node) Open(ctx context.Context, flags uint32) (_ fs.FileHandle, _ uint32, rerr syscall.Errno) {
	ctx, t := n.v.begin(ctx, opOpen)
	defer func() { t.done(rerr, 0) }()
	v := n.v
	if flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_TRUNC|syscall.O_APPEND|syscall.O_CREAT) != 0 {
		return nil, 0, syscall.EROFS
	}
	if v.cfg.NoOpen {
		return nil, 0, syscall.ENOSYS
	}
	p := n.path()
	t.at(p)
	vw, errno := v.resolve(ctx, p)
	if errno != 0 {
		return nil, 0, errno
	}
	if vw.isDir {
		return nil, 0, syscall.EISDIR
	}
	bf, err := v.c.Open(ctx, vw.be, v.readAhead(p))
	if err != nil {
		return nil, 0, ioErrno(err)
	}
	return &fhandle{v: v, f: bf}, fuse.FOPEN_KEEP_CACHE, 0
}

// fhandle is an open cached blob: a whole file, or the bytes of a segment file.
type fhandle struct {
	v *VFS
	f store.BlobFile
}

func (h *fhandle) Read(ctx context.Context, dest []byte, off int64) (res fuse.ReadResult, rerr syscall.Errno) {
	_, t := h.v.begin(ctx, opRead)
	defer func() { t.done(rerr, readSize(res)) }()
	if off < 0 || off >= h.f.N {
		return fuse.ReadResultData(nil), 0
	}
	return h.v.readBlobSpan(ctx, h.f, dest, off)
}

// readBlobSpan fills dest from the blob and answers EIO when the file gives fewer bytes than the blob has. A reply
// that is short in the middle of a blob reads as the end of the file to the kernel, so it never goes out as a success.
func (v *VFS) readBlobSpan(ctx context.Context, bf store.BlobFile, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	n := int(min(int64(len(dest)), bf.N-off))
	m, err := bf.F.ReadAt(dest[:n], bf.Off+off)
	if m < n {
		if err == nil || errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		v.tel.LogError(ctx, "vfs.read.short", err, "offset", off, "asked", n, "got", m, "blob_bytes", bf.N)
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, syscall.EIO
		}
		return nil, fs.ToErrno(err)
	}
	return fuse.ReadResultData(dest[:n]), 0
}

// Flush answers ENOSYS so the kernel stops sending FLUSH.
func (h *fhandle) Flush(ctx context.Context) syscall.Errno {
	_, t := h.v.begin(ctx, opFlush)
	t.done(0, 0)
	return syscall.ENOSYS
}

func (h *fhandle) Release(ctx context.Context) (rerr syscall.Errno) {
	_, t := h.v.begin(ctx, opRelease)
	defer func() { t.done(rerr, 0) }()
	h.f.Close()
	return 0
}

// Lseek answers SEEK_DATA and SEEK_HOLE for a blob that has no hole: the data runs to its end.
func (h *fhandle) Lseek(ctx context.Context, off uint64, whence uint32) (uint64, syscall.Errno) {
	if off >= uint64(h.f.N) {
		return 0, syscall.ENXIO
	}
	switch whence {
	case unix.SEEK_DATA:
		return off, 0
	case unix.SEEK_HOLE:
		return uint64(h.f.N), 0
	}
	return 0, syscall.EINVAL
}

// Fsync succeeds: the lower layer holds nothing dirty.
func (n *Node) Fsync(ctx context.Context, f fs.FileHandle, flags uint32) syscall.Errno { return 0 }

// Read serves handle-less reads when the kernel runs without OPEN (no_open).
func (n *Node) Read(ctx context.Context, f fs.FileHandle, dest []byte, off int64) (res fuse.ReadResult, rerr syscall.Errno) {
	if h, ok := f.(*fhandle); ok {
		return h.Read(ctx, dest, off)
	}
	ctx, t := n.v.begin(ctx, opRead)
	defer func() { t.done(rerr, readSize(res)) }()
	p := n.path()
	t.at(p)
	v := n.v
	vw, errno := v.resolve(ctx, p)
	if errno != 0 {
		return nil, errno
	}
	if vw.isDir {
		return nil, syscall.EISDIR
	}
	bf, err := v.c.Open(ctx, vw.be, v.readAhead(p))
	if err != nil {
		return nil, ioErrno(err)
	}
	defer bf.Close()
	if off < 0 || off >= bf.N {
		return fuse.ReadResultData(nil), 0
	}
	return n.v.readBlobSpan(ctx, bf, dest, off)
}
