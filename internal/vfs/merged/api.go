// Package merged is the merged view of one workspace: the tree of the base commit, read lazily through
// lower.VFS, under the write-capable upper store. It has no kernel interface; a transport serves it.
//
// Lock order: FS.gate, FS.mu, then the locks of the upper store. A call reads the base tree before it takes FS.mu and
// never holds FS.mu across a read of the base tree.
package merged

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"syscall"

	"go.majorcontext.com/motte/internal/vfs/upperstore"
)

// Handle is the table key of an item that a lookup or create returned, until Forget.
type Handle uint64

// RootHandle is the handle of the root directory.
const RootHandle Handle = 2

// Kind is the type of a node.
type Kind uint8

const (
	KindFile Kind = iota + 1
	KindDir
	KindSymlink
	KindSpecial
)

// Attr is the state of a node. Unode is zero for a node that only the base tree shows.
type Attr struct {
	Kind         Kind
	Mode         uint32
	Size         int64
	Atime, Mtime int64
	Ctime        int64
	UID, GID     uint32
	Unode        uint64
	// FileID identifies the node for the kernel. It does not change on a copy-up or a rename.
	FileID uint64
}

// Entry is the answer of a call that makes a handle.
type Entry struct {
	Handle Handle
	Attr
}

// DirEntry is one name of a merged directory with the attributes of its node. It makes no handle.
type DirEntry struct {
	Name string
	Attr
}

// Point names a place in a call where a test can interleave another call.
type Point string

const (
	// PointProbed follows the probes of a mutation and precedes FS.mu.
	PointProbed Point = "probed"
	// PointRead follows the entry that a probe read from the store and precedes the read of its attributes.
	PointRead Point = "read"
	// PointParent follows the read of the parent of a node and precedes the read of its attributes.
	PointParent Point = "parent"
	// PointListing follows the lookup of the directory of a listing and precedes its read of the store sequence.
	PointListing Point = "listing"
	// PointPromoted follows the commit of a promotion and precedes the record of its unodes. FS.mu is held.
	PointPromoted Point = "promoted"
	// PointHashing follows the snapshot of Changes and precedes the hashing.
	PointHashing Point = "hashing"
	// PointHeld follows the snapshot of the last pass of Changes, which holds the writers off.
	PointHeld Point = "held"
)

// SetAttr lists the attributes that SetAttr changes. Times are in nanoseconds.
type SetAttr struct {
	Mode         *uint32
	Size         *int64
	Atime, Mtime *int64
}

const (
	maxName = 255
	maxLink = 4096
	// MaxFileSize is the largest file that a write or a copy-up makes: the limit of the shim.
	MaxFileSize = upperstore.MaxFileSize
	// StreamThreshold is the size from which a copy-up streams the blob with the hash check.
	StreamThreshold = 16 << 20
)

func errnoIn(ctx context.Context, err error) error {
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return syscall.EINTR
	}
	return errno(err)
}

func errno(err error) error {
	var e syscall.Errno
	switch {
	case err == nil:
		return nil
	case errors.As(err, &e):
		return e
	case errors.Is(err, upperstore.ErrNoXattr):
		return syscall.ENODATA
	case errors.Is(err, fs.ErrNotExist):
		return syscall.ENOENT
	case errors.Is(err, fs.ErrExist):
		return syscall.EEXIST
	case errors.Is(err, upperstore.ErrNotDir):
		return syscall.ENOTDIR
	case errors.Is(err, upperstore.ErrNotFile):
		return syscall.EISDIR
	case errors.Is(err, upperstore.ErrNotEmpty):
		return syscall.ENOTEMPTY
	case errors.Is(err, upperstore.ErrInvalid):
		return syscall.EINVAL
	case errors.Is(err, upperstore.ErrTooBig):
		return syscall.ENAMETOOLONG
	}
	return fmt.Errorf("%w: %w", syscall.EIO, err)
}
