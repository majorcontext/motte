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
	out, err := g.run(ctx, nil, "rev-list", "--objects", "--no-object-names", omitBlobs, "--filter-print-omitted", importRef)
	if err != nil {
		return commit, err
	}
	var stats HistoryStats
	logf := func(string, ...any) {}
	objects, err := g.putLarge(ctx, st, out, logf)
	if err != nil {
		return commit, err
	}
	pack, idx, size, err := g.packObjects(ctx, objects)
	if err != nil {
		return commit, err
	}
	defer func() { _ = os.Remove(pack); _ = os.Remove(idx) }()
	if size <= historyPackBytes {
		if err = sendPack(ctx, st, pack, idx, &stats, logf, head[:12]); !errors.Is(err, store.ErrPackTooLarge) {
			return commit, err
		}
	}
	return commit, g.uploadChunks(ctx, st, objects, &stats, logf, head[:12])
}
