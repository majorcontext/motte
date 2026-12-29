package materialize

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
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

func (s oneFile) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	out := make([][]byte, len(shas))
	for i := range out {
		out[i] = s.body
	}
	return out, nil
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

// The marker names a commit as complete, so Materialize must flush the checkout first and write no marker when
// the flush fails.
func TestMaterializeFlushesBeforeTheMarkerAndWritesNoMarkerOnFailure(t *testing.T) {
	body := []byte("x")
	e := store.Entry{Name: "f", Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, body), Size: 1}
	st := oneFile{tree: gitpack.Hash(gitpack.Tree, store.EncodeTree([]store.Entry{e})), e: e, body: body}
	for _, flushErr := range []error{nil, errors.New("flush failed")} {
		dir := t.TempDir()
		dest, marker := filepath.Join(dir, "co"), filepath.Join(dir, "marker")
		var flushed string
		var markerAtFlush, fileAtFlush bool
		old := syncFS
		syncFS = func(root string) error {
			flushed = root
			_, merr := os.Stat(marker)
			_, ferr := os.Stat(filepath.Join(root, "f"))
			markerAtFlush, fileAtFlush = merr == nil, ferr == nil
			return flushErr
		}
		err := Materialize(t.Context(), st, gitpack.Hash(gitpack.Commit, []byte("c")), dest, marker, os.Getuid(), os.Getgid())
		syncFS = old
		_, merr := os.Stat(marker)
		if flushed != dest || markerAtFlush || !fileAtFlush {
			t.Errorf("flush of %q with marker=%v file=%v, want the checkout flushed after its files and before the marker", flushed, markerAtFlush, fileAtFlush)
		}
		if (err != nil) != (flushErr != nil) || (merr == nil) != (flushErr == nil) {
			t.Errorf("flush error %v: Materialize = %v, marker stat = %v, want a marker only after a good flush", flushErr, err, merr)
		}
	}
}

type dupTree struct {
	store.Store
	tree  gitpack.SHA
	es    []store.Entry
	blobs map[gitpack.SHA][]byte
}

func (s dupTree) Commit(context.Context, gitpack.SHA) (gitpack.SHA, time.Time, error) {
	return s.tree, time.Unix(1, 0), nil
}

func (s dupTree) TreeBulk(context.Context, gitpack.SHA, int) ([]*store.Tree, error) {
	return []*store.Tree{store.NewTree(s.tree, s.es)}, nil
}

func (s dupTree) Blobs(_ context.Context, shas []gitpack.SHA) ([][]byte, error) {
	out := make([][]byte, len(shas))
	for i, h := range shas {
		out[i] = s.blobs[h]
	}
	return out, nil
}

// A tree that lists a symlink and then a file of the same name must not write the file through the link: the
// target outside dest keeps its bytes and its mode.
func TestMaterializeDoesNotWriteThroughASymlinkOfTheSameCheckout(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	outside := filepath.Join(root, "outside.txt")
	if err := os.WriteFile(outside, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	link, payload := []byte(outside), []byte("PWNED")
	es := []store.Entry{
		{Name: "a", Mode: 0o120000, SHA: gitpack.Hash(gitpack.Blob, link), Size: int64(len(link))},
		{Name: "a", Mode: 0o100755, SHA: gitpack.Hash(gitpack.Blob, payload), Size: int64(len(payload))},
	}
	st := dupTree{
		tree:  gitpack.Hash(gitpack.Tree, store.EncodeTree(es)),
		es:    es,
		blobs: map[gitpack.SHA][]byte{gitpack.Hash(gitpack.Blob, link): link, gitpack.Hash(gitpack.Blob, payload): payload},
	}
	err := Materialize(t.Context(), st, gitpack.Hash(gitpack.Commit, []byte("c")), filepath.Join(root, "co"), filepath.Join(root, "marker"), os.Getuid(), os.Getgid())
	got, _ := os.ReadFile(outside)
	fi, _ := os.Stat(outside)
	if err == nil || !strings.Contains(err.Error(), "vfs: write a:") {
		t.Fatalf("Materialize = %v, want the writer to refuse the second entry of the name", err)
	}
	if err == nil || string(got) != "keep" || fi.Mode().Perm() != 0o600 {
		t.Errorf("Materialize = %v, outside file %q mode %v, want an error and the file unchanged", err, got, fi.Mode().Perm())
	}
}

func TestACheckoutLeavesOutTheDirectoriesOfTheTools(t *testing.T) {
	t.Parallel()
	body := []byte("x")
	sha := gitpack.Hash(gitpack.Blob, body)
	var es []store.Entry
	for _, n := range []string{".GIT", ".git", ".gitignore", ".jj", "a", "git~1"} {
		es = append(es, store.Entry{Name: n, Mode: 0o100644, SHA: sha, Size: 1})
	}
	st := dupTree{tree: gitpack.Hash(gitpack.Tree, store.EncodeTree(es)), es: es, blobs: map[gitpack.SHA][]byte{sha: body}}
	dest := filepath.Join(t.TempDir(), "co")
	if _, _, err := materialize(t.Context(), st, gitpack.Hash(gitpack.Commit, []byte("c")), dest, filepath.Join(t.TempDir(), "marker"), os.Getuid(), os.Getgid()); err != nil {
		t.Fatal(err)
	}
	ds, err := os.ReadDir(dest)
	var got []string
	for _, d := range ds {
		got = append(got, d.Name())
	}
	if want := []string{".gitignore", "a"}; err != nil || !slices.Equal(got, want) {
		t.Errorf("the checkout holds %q, %v, want %q", got, err, want)
	}
}
