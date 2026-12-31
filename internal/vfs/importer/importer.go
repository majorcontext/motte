package importer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sync/errgroup"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/internal/vfs/store"
)

const importRef = "refs/motte/import"

func checkRemote(remote string) error {
	u, err := url.Parse(remote)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" {
		return errors.New("vfs: remote must be an HTTPS URL with a host")
	}
	return nil
}

func checkRef(ref string) error {
	if strings.HasPrefix(ref, "-") || !refname.Valid(ref) {
		return errors.New("vfs: expected a ref name or full object ID without a leading dash")
	}
	return nil
}

// Import fetches ref of the remote with the given history depth (zero is the whole history) and uploads its objects
// with an import grant: each blob over 16 MiB alone, by putLarge, and the rest as one pack when it is at most
// historyPackBytes and the store takes it, else as packs of at most historyChunkBytes inflated. It returns the commit
// that ref named.
func Import(ctx context.Context, st HistoryStore, remote, ref string, depth int) (gitpack.SHA, error) {
	if err := checkRemote(remote); err != nil {
		return gitpack.SHA{}, err
	}
	if err := checkRef(ref); err != nil {
		return gitpack.SHA{}, err
	}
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
	for _, args := range [][]string{{"init", "--bare", "--quiet"}, append(fetch, "--", remote, "+"+ref+":"+importRef)} {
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
	_, err = g.uploadRevs(ctx, st, head[:12], depth == 1, importRef)
	return commit, err
}

// uploadRevs uploads the objects that the revisions name, as Import does, and returns the bytes of the packs.
func (g gitRepo) uploadRevs(ctx context.Context, st HistoryStore, label string, incremental bool, revs ...string) (int64, error) {
	out, err := g.run(ctx, nil, append([]string{"rev-list", "--objects", "--no-object-names", omitBlobs, "--filter-print-omitted"}, revs...)...)
	if err != nil {
		return 0, err
	}
	var counts importCounts
	var objects string
	if incremental {
		objects, counts, err = g.missing(ctx, st, out)
	} else {
		objects, err = g.putLarge(ctx, st, out, func(string, ...any) {})
	}
	if err != nil {
		return 0, err
	}
	var sent int64
	if objects != "" {
		sent, err = g.sendObjects(ctx, st, label, objects)
	}
	if incremental && err == nil {
		slog.InfoContext(ctx, "depth one imported", "sent_objects", counts.sent, "sent_bytes", counts.sentBytes,
			"skipped_objects", counts.skipped, "skipped_bytes", counts.skippedBytes, "pack_bytes", sent)
	}
	return sent, err
}

func (g gitRepo) sendObjects(ctx context.Context, st HistoryStore, label, objects string) (int64, error) {
	var stats HistoryStats
	logf := func(string, ...any) {}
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

type importCounts struct {
	sent, skipped           int
	sentBytes, skippedBytes int64
}

func (g gitRepo) missing(ctx context.Context, st HistoryStore, out string) (string, importCounts, error) {
	var counts importCounts
	names := strings.Split(out, "\n")
	shas := make([]gitpack.SHA, len(names))
	for i, name := range names {
		sha, err := gitpack.ParseSHA(strings.TrimPrefix(name, "~"))
		if err != nil {
			return "", counts, err
		}
		shas[i] = sha
	}
	held := make([]bool, len(names))
	group, check := errgroup.WithContext(ctx)
	group.SetLimit(4)
	for i := 0; i < len(shas); i += hasBatch {
		batch := shas[i:min(i+hasBatch, len(shas))]
		group.Go(func() error {
			if err := check.Err(); err != nil {
				return err
			}
			have, err := st.Has(check, batch)
			if err != nil {
				return err
			}
			if len(have) != len(batch) {
				return fmt.Errorf("vfs: got %d answers for %d objects", len(have), len(batch))
			}
			copy(held[i:], have)
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return "", counts, err
	}
	sizes, err := g.run(ctx, strings.NewReader(strings.ReplaceAll(out, "~", "")+"\n"), "cat-file", "--batch-check=%(objectsize)")
	if err != nil {
		return "", counts, err
	}
	lines := strings.Split(sizes, "\n")
	if len(lines) != len(names) {
		return "", counts, errors.New("vfs: incomplete object sizes")
	}
	var rest []string
	for i, name := range names {
		size, err := strconv.ParseInt(lines[i], 10, 64)
		if err != nil {
			return "", counts, err
		}
		large := strings.HasPrefix(name, "~")
		if held[i] || large && size > gitpack.MaxLargeObjectBytes {
			counts.skipped++
			counts.skippedBytes += size
			continue
		}
		if large {
			if err := g.putBlob(ctx, st, shas[i], func(string, ...any) {}); err != nil {
				return "", counts, err
			}
		} else {
			rest = append(rest, name)
		}
		counts.sent++
		counts.sentBytes += size
	}
	return strings.Join(rest, "\n"), counts, nil
}
