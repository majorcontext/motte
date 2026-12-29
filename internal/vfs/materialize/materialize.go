package materialize

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"syscall"
	"time"

	"go.opentelemetry.io/otel/attribute"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/upperdir"
)

type matFile struct {
	path string
	e    store.Entry
}

// Materialize writes the tree of commit below dest, for a workspace that has only a disk. A
// marker file records a finished checkout; Materialize then changes nothing, whatever commit the marker
// names, so a restart never overwrites the edits of the workspace. A half-written checkout has no marker, and
// Materialize removes it and writes it again.
func Materialize(ctx context.Context, st store.Store, commit gitpack.SHA, dest, marker string, uid, gid int) error {
	return MaterializeWith(ctx, tel.Telemetry{}, st, commit, dest, marker, uid, gid)
}

// MaterializeWith is Materialize under the span vfs.materialize, with the files, bytes and store calls of the checkout.
func MaterializeWith(ctx context.Context, tl tel.Telemetry, st store.Store, commit gitpack.SHA, dest, marker string, uid, gid int) error {
	ctx, span := tl.Start(ctx, "vfs.materialize")
	if _, err := os.Stat(marker); err == nil {
		span.SetAttributes(attribute.Bool("skipped", true))
		tel.Finish(span, nil)
		return nil
	}
	var calls int64
	if c, ok := st.(interface{ Calls() int64 }); ok {
		calls = -c.Calls()
	}
	files, bytes, err := materialize(ctx, st, commit, dest, marker, uid, gid)
	if c, ok := st.(interface{ Calls() int64 }); ok {
		calls += c.Calls()
	}
	span.SetAttributes(attribute.Int("files", files), attribute.Int64("bytes", bytes), attribute.Int64("store_calls", calls))
	if err != nil {
		tl.LogError(ctx, "vfs.materialize failed", err)
	}
	tel.Finish(span, err)
	return err
}

func materialize(ctx context.Context, st store.Store, commit gitpack.SHA, dest, marker string, uid, gid int) (int, int64, error) {
	treeSHA, when, err := st.Commit(ctx, commit)
	if err != nil {
		return 0, 0, err
	}
	if err := os.RemoveAll(dest); err != nil {
		return 0, 0, err
	}
	if err := os.MkdirAll(dest, 0o755); err != nil {
		return 0, 0, err
	}
	if err := os.Lchown(dest, uid, gid); err != nil {
		return 0, 0, err
	}
	c := store.NewCache(st, "")
	var files []matFile
	if err := walkTree(ctx, c, treeSHA, "", dest, uid, gid, upperdir.NewBudget(maxPathBytes), &files); err != nil {
		return 0, 0, err
	}
	var size int64
	for _, f := range files {
		size += f.e.Size
	}
	if err := writeFiles(ctx, st, files, dest, when, uid, gid); err != nil {
		return len(files), size, err
	}
	if err := syncFS(dest); err != nil {
		return len(files), size, err
	}
	return len(files), size, writeMarker(marker, commit)
}

// maxPathBytes is the budget of the paths of a checkout, about 5 million paths.
const maxPathBytes = 1 << 30

// walkTree makes the directories below sha and lists the files. It leaves out the entries of a version control tool.
func walkTree(ctx context.Context, c *store.Cache, sha gitpack.SHA, rel, dest string, uid, gid int, left *upperdir.Budget, files *[]matFile) error {
	t, err := c.Tree(ctx, sha)
	if err != nil {
		return err
	}
	for i, e := range t.Entries {
		if t.Control(i) {
			continue
		}
		p := path.Join(rel, e.Name)
		if err := left.Spend(ctx, p); err != nil {
			return err
		}
		full := filepath.Join(dest, p)
		switch {
		case e.IsDir() || e.IsGitlink():
			if err := os.Mkdir(full, 0o755); err != nil {
				return err
			}
			if err := os.Lchown(full, uid, gid); err != nil {
				return err
			}
			if e.IsDir() {
				if err := walkTree(ctx, c, e.SHA, p, dest, uid, gid, left, files); err != nil {
					return err
				}
			}
		default:
			*files = append(*files, matFile{p, e})
		}
	}
	return nil
}

func writeFiles(ctx context.Context, st store.Store, files []matFile, dest string, when time.Time, uid, gid int) error {
	const batchFiles, batchBytes = 4096, 8 << 20
	for len(files) > 0 {
		n, size := 0, int64(0)
		for n < len(files) && n < batchFiles && (n == 0 || size+files[n].e.Size <= batchBytes) {
			size += files[n].e.Size
			n++
		}
		if f := files[0]; f.e.Size > gitpack.MaxObjectBytes && !f.e.IsSymlink() {
			if err := writeLarge(ctx, st, f, filepath.Join(dest, f.path), when, uid, gid); err != nil {
				return fmt.Errorf("vfs: write %s: %w", f.path, err)
			}
			files = files[1:]
			continue
		}
		shas := make([]gitpack.SHA, n)
		for i, f := range files[:n] {
			shas[i] = f.e.SHA
		}
		blobs, err := st.Blobs(ctx, shas)
		if err != nil {
			return err
		}
		for i, f := range files[:n] {
			if err := writeEntry(filepath.Join(dest, f.path), f.e, blobs[i], when, uid, gid); err != nil {
				return fmt.Errorf("vfs: write %s: %w", f.path, err)
			}
		}
		files = files[n:]
	}
	return nil
}

// writeLarge streams a file over gitpack.MaxObjectBytes from the store to its place, and leaves no part of it when
// the stream fails.
func writeLarge(ctx context.Context, st store.Store, f matFile, full string, when time.Time, uid, gid int) error {
	mode := os.FileMode(0o644)
	if f.e.IsExec() {
		mode = 0o755
	}
	out, err := createFile(full, mode)
	if err != nil {
		return err
	}
	err = store.CopyBlob(ctx, st, f.e.SHA, f.e.Size, out)
	if err == nil {
		err = out.Chmod(mode)
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(full)
		return err
	}
	if err := os.Lchown(full, uid, gid); err != nil {
		return err
	}
	return os.Chtimes(full, when, when)
}

// createFile makes a new file and never opens an existing path, so an entry that an earlier entry of the checkout
// made as a symlink cannot redirect the write.
func createFile(full string, mode os.FileMode) (*os.File, error) {
	return os.OpenFile(full, os.O_CREATE|os.O_EXCL|os.O_WRONLY|syscall.O_NOFOLLOW, mode)
}

func writeEntry(full string, e store.Entry, data []byte, when time.Time, uid, gid int) error {
	if e.IsSymlink() {
		if err := os.Symlink(string(data), full); err != nil {
			return err
		}
		return os.Lchown(full, uid, gid)
	}
	mode := os.FileMode(0o644)
	if e.IsExec() {
		mode = 0o755
	}
	out, err := createFile(full, mode)
	if err != nil {
		return err
	}
	_, err = out.Write(data)
	if err == nil {
		err = out.Chmod(mode)
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Lchown(full, uid, gid); err != nil {
		return err
	}
	return os.Chtimes(full, when, when)
}

func writeMarker(marker string, commit gitpack.SHA) error {
	f, err := os.OpenFile(marker, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, err = f.WriteString(commit.String() + "\n")
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return syncDir(filepath.Dir(marker))
}

// syncFS writes the checkout to disk before the marker records it. Linux syncs the whole file system and macOS each
// entry; another system has no sync.
var syncFS = func(string) error { return nil }

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}
