package land

import (
	"cmp"
	"context"
	"errors"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/linemerge"
)

var errNoMerge = errors.New("land: the path cannot merge")

func pathOf(n *node) string {
	if n.leaf == nil {
		return ""
	}
	return n.leaf.Path
}

// canMerge sets the paths that apply merges, and reports whether the change itself names every clashing path. Each commit
// must then also modify, and nothing else, the ones that it touches (see mergeable).
func (b *Batch) canMerge(hits []string, set *pathSet) bool {
	b.merging = make(map[string]struct{}, len(hits))
	for _, h := range hits {
		if _, own := set.seen[h]; !own {
			return false
		}
		b.merging[h] = struct{}{}
	}
	return true
}

// mergeable reports whether ch leaves the paths that apply merges alone or modifies one.
func (b *Batch) mergeable(ch Change) bool {
	_, hit := b.merging[ch.Path]
	return !hit || ch.Old != nil && ch.New != nil
}

func regular(mode uint32) bool { return mode == 0o100644 || mode == 0o100755 }

// mergeLeaf returns the entry that a change of one regular file makes on cur, the entry of the running tip, when the
// tip changed the file too. It merges the lines of the base blob, the tip blob and the change blob, and returns
// errNoMerge when it cannot.
func (b *Batch) mergeLeaf(ctx context.Context, cur Entry, had bool, ch *Change) (Entry, error) {
	if ch == nil || ch.Old == nil || ch.New == nil || !had || ch.Old.Mode != ch.New.Mode || cur.Mode != ch.Old.Mode || !regular(cur.Mode) {
		return Entry{}, errNoMerge
	}
	if cur.SHA == ch.Old.SHA {
		return Entry{Name: cur.Name, Mode: cur.Mode, SHA: ch.New.SHA}, nil
	}
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}
	var blobs [3][]byte
	size := 0
	for i, sha := range [3]gitpack.SHA{ch.Old.SHA, cur.SHA, ch.New.SHA} {
		data, err := b.mergeBlob(ctx, sha)
		if errors.Is(err, linemerge.ErrTooLarge) {
			err = errNoMerge
		}
		if err != nil {
			return Entry{}, err
		}
		blobs[i] = data
		size += len(data)
	}
	if err := b.step(size / mergeBytes); err != nil {
		return Entry{}, err
	}
	var stop error
	merged, err := linemerge.Merge(blobs[0], blobs[1], blobs[2], func(n int) error {
		stop = cmp.Or(ctx.Err(), b.step(n))
		return stop
	})
	if stop != nil {
		return Entry{}, stop
	}
	if err != nil {
		return Entry{}, errNoMerge
	}
	return Entry{Name: cur.Name, Mode: cur.Mode, SHA: b.put(gitpack.Blob, merged)}, nil
}

// mergeHeld is the most that the read of a blob to merge holds: the blob, and for a delta its base and its parts, which
// have about the size of the blob.
const mergeHeld = 4 * linemerge.MaxBytes

// mergeBlob reads a blob that is small enough to merge. The batch counts three times its size, for the working
// memory of the merge.
func (b *Batch) mergeBlob(ctx context.Context, sha gitpack.SHA) ([]byte, error) {
	if i, ok := b.byID[sha]; ok {
		if b.objs[i].Type != gitpack.Blob {
			return nil, errNoMerge
		}
		return b.objs[i].Data, nil
	}
	if err := b.step(readSteps); err != nil {
		return nil, err
	}
	t, data, err := b.read(ctx, sha, mergeHeld)
	if err != nil {
		return nil, err
	}
	if len(data) > linemerge.MaxBytes {
		return nil, linemerge.ErrTooLarge
	}
	if err := b.charge(2 * int64(len(data))); err != nil {
		return nil, err
	}
	if t != gitpack.Blob {
		return nil, errNoMerge
	}
	return data, nil
}
