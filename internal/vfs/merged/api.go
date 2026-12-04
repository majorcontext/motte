// Package merged is the merged view of one workspace: the tree of the base commit, read lazily through
// lower.VFS, under the write-capable upper store. It has no kernel interface; a transport serves it.
//
// Lock order: FS.mu, then the locks of the upper store. A call reads the base tree before it takes FS.mu and
// never holds FS.mu across a read of the base tree.
package merged

import (
	"errors"
	"fmt"
	"io/fs"
	"syscall"

	"github.com/majorcontext/motte/internal/vfs/upperstore"
)

// Handle is a node number of one connection, from a lookup, create or readdir answer until Forget.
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
	UID, GID     uint32
	Unode        uint64
}

// Entry is the answer of a call that makes a handle.
type Entry struct {
	Handle Handle
	Attr
}

// DirEntry is one name of a merged directory, with the handle that the listing made for it.
type DirEntry struct {
	Name string
	Entry
}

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

func errno(err error) error {
	var e syscall.Errno
	switch {
	case err == nil:
		return nil
	case errors.As(err, &e):
		return e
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
