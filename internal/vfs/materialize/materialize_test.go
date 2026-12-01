package materialize

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
)

type oneFile struct {
	store.Store
	tree gitpack.SHA
	e    store.Entry
	body []byte
}

func (s oneFile) Commit(context.Context, gitpack.SHA) (gitpack.SHA, time.Time, error) {
	return s.tree, time.Unix(1, 0), nil
}

func (s oneFile) TreeBulk(context.Context, gitpack.SHA, int) ([]*store.Tree, error) {
	return []*store.Tree{store.NewTree(s.tree, []store.Entry{s.e})}, nil
}

func (s oneFile) OpenBlob(context.Context, gitpack.SHA) (int64, io.ReadCloser, error) {
	return int64(len(s.body)), io.NopCloser(bytes.NewReader(s.body)), nil
}

// A file over 16 MiB must be written from the stream of the store, as Blobs refuses it, and a stream that does not
// hash to its name must leave no file.
func TestMaterializeStreamsAFileOverTheMemoryLimit(t *testing.T) {
	t.Parallel()
	big := bytes.Repeat([]byte("large "), gitpack.MaxObjectBytes/6+1)
	e := store.Entry{Name: "big.bin", Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, big), Size: int64(len(big))}
	for _, body := range [][]byte{append([]byte("x"), big[1:]...), big} {
		dir := t.TempDir()
		err := writeFiles(t.Context(), oneFile{e: e, body: body}, []matFile{{"big.bin", e}}, dir, time.Unix(1, 0), os.Getuid(), os.Getgid())
		got, rerr := os.ReadFile(filepath.Join(dir, "big.bin"))
		if (err == nil) != bytes.Equal(body, big) || (err == nil) != (rerr == nil) || err == nil && !bytes.Equal(got, big) {
			t.Errorf("write of %d bytes: %v, read %v: want the file only for the right bytes", len(body), err, rerr)
		}
	}
}
