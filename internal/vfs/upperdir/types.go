// Package upperdir reads the upper directory of the kernel overlay that serves a mount-mode workspace and
// reports which paths differ from the base tree that the read-only lower layer serves. It knows the
// trusted.overlay.* markers (whiteout, opaque, redirect, metacopy) and holds no state.
package upperdir

import (
	"context"
	"errors"
	"hash/fnv"
	"io/fs"
	"sort"
	"strings"
)

const (
	KindFile    = "file"
	KindSymlink = "symlink"
	KindDir     = "dir"
	KindDeleted = "deleted"
)

const (
	XattrOpaque   = "trusted.overlay.opaque"
	XattrRedirect = "trusted.overlay.redirect"
	XattrMetacopy = "trusted.overlay.metacopy"
)

// Entry is one path of the merged view that differs from the base tree.
type Entry struct {
	Path      string
	Kind      string
	Exec      bool
	Opaque    bool
	Origin    string // base path whose blob is the content, when the upper entry holds none
	NoContent bool
	Ctime     int64
}

// Dirent is the lstat of one upper entry. Ctime is in nanoseconds.
type Dirent struct {
	Name     string
	Mode     fs.FileMode
	Whiteout bool
	Size     int64
	Ctime    int64
	Ino      uint64
}

// Blob is one regular file or symlink of a directory, from one inode. Data is the file bytes or the symlink
// target; a regular file past the limit has none. Size is len(Data) when Data is set.
type Blob struct {
	Mode    fs.FileMode
	Size    int64
	Data    []byte
	HasData bool
	// Read counts the bytes read from the file, also when Read discards them.
	Read int64
}

// FS opens the directories of an upper directory. The empty path is the root, and a missing path answers
// an error that matches fs.ErrNotExist.
type FS interface {
	Open(path string) (Dir, error)
}

// Dir is an open directory. A name is one entry of the directory, never a path.
type Dir interface {
	// Entries lists the entries with their lstat.
	Entries() ([]Dirent, error)
	// Stat is the lstat of the directory itself.
	Stat() (Dirent, error)
	Lstat(name string) (Dirent, error)
	// Attr reads an attribute of the directory itself.
	Attr(attr string) (value string, ok bool, err error)
	// OpenAttrs opens a regular file of the directory for its attributes.
	OpenAttrs(name string) (FileAttrs, error)
	Read(name string, limit int64) (Blob, error)
	// Open opens a child directory.
	Open(name string) (Dir, error)
	Close() error
}

// FileAttrs is an open regular file. Stat is the stamp that the scan puts in its token and must run after the
// last Attr read.
type FileAttrs interface {
	Attr(attr string) (value string, ok bool, err error)
	Stat() (Dirent, error)
	Close() error
}

// BaseEntry is one entry of a base directory.
type BaseEntry struct {
	Name    string
	Dir     bool
	Symlink bool
	Exec    bool
	// Hidden marks an entry that the mount leaves out. Lookup answers it, because an upper directory that an earlier
	// mount wrote can name it as an origin; an upper directory of its name replaces it. List leaves it out.
	Hidden bool
}

// BaseTree reads the base tree. Paths use "/" and the empty path is the root. A submodule is a directory
// with no entries, as the mount shows it.
type BaseTree interface {
	Lookup(ctx context.Context, path string) (BaseEntry, bool, error)
	List(ctx context.Context, dir string) ([]BaseEntry, error)
}

// Skip is a set of merged directory paths that Scan and Fingerprint do not enter. A nil Skip skips nothing. The
// caller proves that the base tree holds no entry at a skipped path.
type Skip map[string]struct{}

// NewSkip builds a Skip from paths.
func NewSkip(paths []string) Skip {
	if len(paths) == 0 {
		return nil
	}
	s := make(Skip, len(paths))
	for _, p := range paths {
		s[p] = struct{}{}
	}
	return s
}

func (s Skip) id() uint64 {
	if len(s) == 0 {
		return 0
	}
	paths := make([]string, 0, len(s))
	for p := range s {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	h := fnv.New64a()
	for _, p := range paths {
		_, _ = h.Write([]byte(p))
		_, _ = h.Write([]byte{0})
	}
	return h.Sum64() | 1
}

func (s Skip) has(p string) bool {
	_, ok := s[p]
	return ok
}

func join(dir, name string) string {
	if dir == "" {
		return name
	}
	return dir + "/" + name
}

// reserved reports whether the root entry name belongs to the version control shims.
func reserved(dir, name string) bool {
	return dir == "" && (name == ".jj" || name == ".git" || name == ".jj-unsynced" || name == ".jj-unsynced.new")
}

func notExist(err error) bool { return errors.Is(err, fs.ErrNotExist) }

func parent(p string) string {
	i := strings.LastIndexByte(p, '/')
	if i < 0 {
		return ""
	}
	return p[:i]
}
