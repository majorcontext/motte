// Package upperstore holds the durable state of the upper of the macOS merged file system: a redo log of
// records plus immutable version files. It reaches the disk only through Disk.
package upperstore

import "io"

// Entry is one name of a directory.
type Entry struct {
	Name string
	Dir  bool
}

// File is an open file. Sync makes the data durable: F_FULLFSYNC on darwin, fsync elsewhere.
type File interface {
	io.ReaderAt
	io.WriterAt
	io.Closer
	Truncate(size int64) error
	Sync() error
	Size() (int64, error)
}

// Disk is every call that the store makes to the file system. A missing name answers an error that matches
// fs.ErrNotExist, and an existing one fs.ErrExist.
type Disk interface {
	MkdirAll(path string) error
	Mkdir(path string) error
	// Create makes a new empty file and fails when the name exists.
	Create(path string) (File, error)
	Open(path string) (File, error)
	Rename(oldPath, newPath string) error
	Remove(path string) error
	ReadDir(path string) ([]Entry, error)
	// SyncDir makes the entries of a directory durable.
	SyncDir(path string) error
	// Lock takes an exclusive lock on a file that it creates, and fails when another holder has it.
	Lock(path string) (io.Closer, error)
	// Point names a place in the store where a fault can stop it. The real disk answers nil.
	Point(name string) error
}

// Names of the interruption points that the store passes to Disk.Point.
const (
	PointBeforeAppend       = "before-append"
	PointAfterAppend        = "after-append"
	PointBeforeVersionFsync = "before-version-fsync"
	PointAfterVersionFsync  = "after-version-fsync"
	PointBeforeDirFsync     = "before-dir-fsync"
	PointBeforeSegmentFsync = "before-segment-fsync"
	PointAfterSegmentFsync  = "after-segment-fsync"

	PointAfterCapture            = "after-capture"
	PointBeforeSnapshotRename    = "before-snapshot-rename"
	PointAfterSnapshotRename     = "after-snapshot-rename"
	PointBeforeSnapshotCheck     = "before-snapshot-check"
	PointBeforeEncode            = "before-encode"
	PointBeforeSwap              = "before-swap"
	PointBeforeOldSnapshotDelete = "before-old-snapshot-delete"
	PointBeforeOldSegmentDelete  = "before-old-segment-delete"
	PointBeforeVersionDelete     = "before-version-delete"
	PointAfterCleanup            = "after-cleanup"
	PointReadReferenced          = "read-referenced"
)
