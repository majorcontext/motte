// Package gitproto speaks the git smart HTTP protocol over an object reader: ref advertisement, protocol v2 fetch
// and ls-refs, and the commands and report of receive-pack. It has no HTTP, grant or storage code.
package gitproto

import (
	"context"
	"errors"
	"io"
	"strings"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/refname"
)

// Agent is the agent capability of both services.
const Agent = "motte"

// MaxTracked bounds the objects that one fetch holds in its sets.
const MaxTracked = 1000000

var ErrNotFound = errors.New("gitproto: object not found")

var ErrTooLarge = errors.New("gitproto: fetch has too many objects")

// RequestError is a request that the protocol refuses. Its text is safe to send to the client.
type RequestError string

func (e RequestError) Error() string { return string(e) }

// Objects is the object reader of one repository. Get answers ErrNotFound for an absent object.
type Objects interface {
	Get(ctx context.Context, sha gitpack.SHA) (gitpack.Type, []byte, error)
	Has(ctx context.Context, shas []gitpack.SHA) ([]bool, error)
}

// ErrLarge is a Get of an object that Objects reads only as a stream, because it holds no such object in memory.
var ErrLarge = errors.New("gitproto: the object is read as a stream")

// Streamer is an optional method of Objects: it reads an object that Get answers with ErrLarge. A fetch sends that
// object from the stream, one buffer at a time.
type Streamer interface {
	Stream(ctx context.Context, sha gitpack.SHA) (gitpack.Type, int64, io.ReadCloser, error)
}

// getMeta is Get for a walk, which reads commits, trees and tags: an object that Get answers with ErrLarge is a blob,
// whose bytes no walk reads. Only the pack write reads a large blob, as a stream.
func getMeta(ctx context.Context, objs Objects, sha gitpack.SHA) (gitpack.Type, []byte, error) {
	t, data, err := objs.Get(ctx, sha)
	if errors.Is(err, ErrLarge) {
		return gitpack.Blob, nil, nil
	}
	return t, data, err
}

// Prefetcher is an optional method of Objects: it reads the objects of shas ahead, so the Get calls that follow cost
// few reads. It never fails a fetch.
type Prefetcher interface {
	Prefetch(ctx context.Context, shas []gitpack.SHA)
}

// CommitSource is an optional method of Objects: it returns the tree, the parents and the commit time of a commit from a
// commit graph, without reading the commit object, and false when no graph holds the commit.
type CommitSource interface {
	CommitInfo(ctx context.Context, sha gitpack.SHA) (tree gitpack.SHA, parents []gitpack.SHA, when int64, ok bool, err error)
}

// Copier is an optional method of Objects. Copy calls fn once for each of shas, in an order of its own choice, with
// the stored pack entry of the object when a pack can copy it as it is, with an entry that holds the whole object when
// the caller must deflate it, and with nil when the caller must read the object with Get. The entry is valid until fn
// returns.
type Copier interface {
	Copy(ctx context.Context, shas []gitpack.SHA, fn func(sha gitpack.SHA, raw *gitpack.Raw) error) error
}

// Ref is a ref under its git name.
type Ref struct {
	Name string
	SHA  gitpack.SHA
}

const headsPrefix = "refs/heads/"

// GitRefName is the git name of a stored ref. A stored name that does not start with refs/ is a branch. A stored
// name under refs/heads/ has no git name, because the git name would address the branch of the rest.
func GitRefName(stored string) (string, bool) {
	switch {
	case strings.HasPrefix(stored, headsPrefix):
		return "", false
	case strings.HasPrefix(stored, "refs/"):
		return stored, true
	}
	return headsPrefix + stored, true
}

// StoredRefName is the stored name of a git ref, or false when no push may write it.
func StoredRefName(git string) (string, bool) {
	name := git
	if rest, ok := strings.CutPrefix(git, headsPrefix); ok {
		name = rest
		if strings.HasPrefix(rest, "refs/") {
			return "", false
		}
	} else if !strings.HasPrefix(git, "refs/") {
		return "", false
	}
	return name, refname.Valid(name)
}

// Zero is the all-zero name that a ref command uses for an absent ref.
var Zero gitpack.SHA
