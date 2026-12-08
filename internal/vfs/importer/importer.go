package importer

import (
	"context"
	"errors"
	"os"
	"strconv"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
)

const importRef = "refs/motte/import"

// Import fetches ref of the remote with the given history depth (zero is the whole history) and uploads its objects
// with an import grant: each blob over 16 MiB alone, by putLarge, and the rest as one pack when it is at most
// historyPackBytes and the store takes it, else as packs of at most historyChunkBytes inflated. It returns the commit
// that ref named.
func Import(ctx context.Context, st HistoryStore, remote, ref string, depth int) (gitpack.SHA, error) {
	dir, err := os.MkdirTemp("", "motte-import-")
	if err != nil {
		return gitpack.SHA{}, err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	g := gitRepo{dir: dir}
	fetch := []string{"fetch", "--no-tags", "--quiet"}
	if depth > 0 {
		fetch = append(fetch, "--depth="+strconv.Itoa(depth))
	}
	for _, args := range [][]string{{"init", "--bare", "--quiet"}, append(fetch, remote, "+"+ref+":"+importRef)} {
		if _, err := g.run(ctx, nil, args...); err != nil {
			return gitpack.SHA{}, err
		}
	}
	head, err := g.run(ctx, nil, "rev-parse", importRef+"^{commit}")
	if err != nil {
		return gitpack.SHA{}, err
	}
	commit, err := gitpack.ParseSHA(head)
	if err != nil {
		return commit, err
	}
	_, err = g.uploadRevs(ctx, st, head[:12], importRef)
	return commit, err
}

// uploadRevs uploads the objects that the revisions name, as Import does, and returns the bytes of the packs.
func (g gitRepo) uploadRevs(ctx context.Context, st HistoryStore, label string, revs ...string) (int64, error) {
	out, err := g.run(ctx, nil, append([]string{"rev-list", "--objects", "--no-object-names", omitBlobs, "--filter-print-omitted"}, revs...)...)
	if err != nil {
		return 0, err
	}
	var stats HistoryStats
	logf := func(string, ...any) {}
	objects, err := g.putLarge(ctx, st, out, logf)
	if err != nil {
		return 0, err
	}
	pack, idx, size, err := g.packObjects(ctx, objects)
	if err != nil {
		return 0, err
	}
	defer func() { _ = os.Remove(pack); _ = os.Remove(idx) }()
	if size <= historyPackBytes {
		if err = sendPack(ctx, st, pack, idx, &stats, logf, label); !errors.Is(err, store.ErrPackTooLarge) {
			return stats.Bytes, err
		}
	}
	err = g.uploadChunks(ctx, st, objects, &stats, logf, label)
	return stats.Bytes, err
}
