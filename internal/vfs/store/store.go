package store

import (
	"context"
	"errors"
	"io"
	"sort"
	"strconv"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
)

type Entry struct {
	Name string
	Mode uint32
	SHA  gitpack.SHA
	Size int64
}

func (e Entry) IsDir() bool     { return e.Mode == 0o40000 }
func (e Entry) IsSymlink() bool { return e.Mode == 0o120000 }
func (e Entry) IsExec() bool    { return e.Mode == 0o100755 }
func (e Entry) IsGitlink() bool { return e.Mode == 0o160000 }

type Tree struct {
	SHA     gitpack.SHA
	Entries []Entry
	byName  map[string]int
	control map[int]struct{}
}

func NewTree(sha gitpack.SHA, es []Entry) *Tree {
	t := &Tree{SHA: sha, Entries: es, byName: make(map[string]int, len(es))}
	for i, e := range es {
		t.byName[e.Name] = i
		if gitpack.ControlName(e.Name) {
			if t.control == nil {
				t.control = map[int]struct{}{}
			}
			t.control[i] = struct{}{}
		}
	}
	return t
}

// Control reports whether entry i has a name that belongs to a version control tool (gitpack.ControlName). A checkout
// or a mount of a commit leaves it out. It stays in Entries, because the hash of the tree covers it.
func (t *Tree) Control(i int) bool {
	_, ok := t.control[i]
	return ok
}

// Index returns the position of the entry name in Entries.
func (t *Tree) Index(name string) (int, bool) {
	i, ok := t.byName[name]
	return i, ok
}

func (t *Tree) Lookup(name string) (Entry, bool) {
	i, ok := t.byName[name]
	if !ok {
		return Entry{}, false
	}
	return t.Entries[i], true
}

// Store is what the daemon needs from the version control store. One method is one remote call.
type Store interface {
	Commit(ctx context.Context, sha gitpack.SHA) (tree gitpack.SHA, when time.Time, err error)
	// TreeBulk returns the tree and its subtrees breadth first until maxEntries entries, with blob sizes.
	TreeBulk(ctx context.Context, sha gitpack.SHA, maxEntries int) ([]*Tree, error)
	Blobs(ctx context.Context, shas []gitpack.SHA) ([][]byte, error)
	PutObjects(ctx context.Context, objs []gitpack.Object) error
	Object(ctx context.Context, sha gitpack.SHA) (gitpack.Type, []byte, error)
}

// BlobStreamer is an optional method of Store: it reads a blob of any size as a stream, which the cache needs for a
// blob over gitpack.MaxObjectBytes, as Blobs refuses one.
type BlobStreamer interface {
	OpenBlob(ctx context.Context, sha gitpack.SHA) (int64, io.ReadCloser, error)
}

// BlobStreamBatcher is an optional method of Store: it reads the blobs of a batch as a stream and calls fn with each blob
// as it arrives, which holds one blob and sends no base64. A store that has no stream answers ErrNoBlobStream.
type BlobStreamBatcher interface {
	StreamBlobs(ctx context.Context, shas []gitpack.SHA, fn func(sha gitpack.SHA, data []byte) error) error
}

// BlobPutter is an optional method of Store: it stores a blob over gitpack.MaxObjectBytes from a stream.
type BlobPutter interface {
	PutBlob(ctx context.Context, sha gitpack.SHA, size int64, r io.Reader) error
}

// CommitWalker is an optional method of Store: it returns the commit sha and its ancestors, raw and breadth first, at
// most limit of them. The store may return fewer when the history is longer than its bounds.
// ErrNoCommitWalk is the answer of a store that has no commit walk route, as an older service.
var ErrNoCommitWalk = errors.New("vfs: the store has no commit walk")

type CommitWalker interface {
	CommitWalk(ctx context.Context, sha gitpack.SHA, limit int) ([]gitpack.Object, error)
}

// HasStore reports which objects the store holds, without reading them.
type HasStore interface {
	Has(ctx context.Context, shas []gitpack.SHA) ([]bool, error)
}

// WorkspaceStore records the head operation and mount commit, ordered by the op-heads generation of the swap.
type WorkspaceStore interface {
	PutWorkspace(ctx context.Context, op, commit string, generation int64) error
}

// EncodeTree serializes entries in git order.
func EncodeTree(es []Entry) []byte {
	sorted := append([]Entry(nil), es...)
	key := func(e Entry) string {
		if e.IsDir() {
			return e.Name + "/"
		}
		return e.Name
	}
	sort.Slice(sorted, func(i, j int) bool { return key(sorted[i]) < key(sorted[j]) })
	var out []byte
	for _, e := range sorted {
		out = strconv.AppendUint(out, uint64(e.Mode), 8)
		out = append(out, ' ')
		out = append(out, e.Name...)
		out = append(out, 0)
		out = append(out, e.SHA[:]...)
	}
	return out
}
