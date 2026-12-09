package store_test

import (
	"context"
	"fmt"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

func (w *world) pushMixedHistory(puts, commits, blobs int) gitpack.SHA {
	w.t.Helper()
	tree := gitpack.Hash(gitpack.Tree, nil)
	var tip gitpack.SHA
	for p := range puts {
		objs := []gitpack.Object{{Type: gitpack.Tree}}
		for c := range commits {
			text := "tree " + tree.String() + "\n"
			if p+c > 0 {
				text += "parent " + tip.String() + "\n"
			}
			text += fmt.Sprintf("committer a <a@b> %d +0000\n\ncommit %d %d\n", 1700000000+p*commits+c, p, c)
			objs = append(objs, gitpack.Object{Type: gitpack.Commit, Data: []byte(text)})
			tip = gitpack.Hash(gitpack.Commit, []byte(text))
		}
		for b := range blobs {
			objs = append(objs, gitpack.Object{Type: gitpack.Blob, Data: fmt.Appendf(nil, "blob %d %d", p, b)})
		}
		if _, err := w.svc.PutObjects(w.t.Context(), repo, objs); err != nil {
			w.t.Fatal(err)
		}
	}
	return tip
}

func TestAWalkOverALayerOverTheWarmLimitReadsItsIndexInChunks(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tip := w.pushMixedHistory(24, 60, 200)
	key, blocks, region, _, err := store.DirBlocks(w.cold(), repo, nil)
	if err != nil || blocks < 20 {
		t.Fatalf("directory layer of %d blocks, %v: the test needs at least 20", blocks, err)
	}
	log := &rangeLog{Store: w.mem, key: key}
	svc := store.New(log, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithWarmLayerBytes(region-1), store.WithWarmChunkBlocks(8))
	got, err := svc.CommitWalk(t.Context(), repo, tip, 24*60, 64<<20, nil)
	if err != nil || len(got) != 24*60 {
		t.Fatalf("walk: %d commits, %v", len(got), err)
	}
	if n, most := len(log.sizes), 1+8+(blocks+7)/8; n > most {
		t.Errorf("a walk of %d commits over a layer of %d blocks over the warm limit made %d reads of its index, want at most %d: the handle, 8 single misses, then chunks of 8 blocks", len(got), blocks, n, most)
	}
}

type blobClassIndex struct{ store.PackIndex }

func (b blobClassIndex) Manifest(ctx context.Context, repo string) (meta.Manifest, error) {
	m, err := b.PackIndex.Manifest(ctx, repo)
	if err != nil {
		return m, err
	}
	mf, err := midx.DecodeManifest(m.Body)
	if err != nil {
		return m, err
	}
	for i := range mf.Layers {
		mf.Layers[i].Class = midx.ClassBlob
	}
	m.Body, err = mf.Encode()
	return m, err
}

func TestAWalkFindsACommitInALayerThatTheManifestCallsBlob(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tip := w.pushMixedHistory(3, 20, 10)
	svc := store.New(w.mem, blobClassIndex{w.meta}, store.WithClock(w.clock), store.WithGrace(grace))
	got, err := svc.CommitWalk(t.Context(), repo, tip, 100, 64<<20, nil)
	if err != nil || len(got) != 60 {
		t.Fatalf("walk: %d commits, %v, want the 60 commits that layers of the wrong class hold", len(got), err)
	}
	if st := svc.CacheStats(); st.WalkBlobSkips == 0 || st.WalkBlobFinds != 60 {
		t.Errorf("%d skips and %d finds in layers of class blob, want skips and one find for each commit", st.WalkBlobSkips, st.WalkBlobFinds)
	}
}

func TestAWalkOfAWideHistoryLooksUpItsFrontierTogether(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tree := gitpack.Hash(gitpack.Tree, nil)
	commit := func(i int, parents ...gitpack.SHA) gitpack.Object {
		text := "tree " + tree.String() + "\n"
		for _, p := range parents {
			text += "parent " + p.String() + "\n"
		}
		return gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "%scommitter a <a@b> %d +0000\n\nc %d\n", text, 1700000000+i, i)}
	}
	tips := make([]gitpack.SHA, 32)
	for round := range 24 {
		objs := []gitpack.Object{{Type: gitpack.Tree}}
		for b := range tips {
			o := commit(round*32+b, tips[b])
			if round == 0 {
				o = commit(b)
			}
			objs, tips[b] = append(objs, o), gitpack.Hash(o.Type, o.Data)
		}
		for i := range 200 {
			objs = append(objs, gitpack.Object{Type: gitpack.Blob, Data: fmt.Appendf(nil, "blob %d %d", round, i)})
		}
		if _, err := w.svc.PutObjects(t.Context(), repo, objs); err != nil {
			t.Fatal(err)
		}
	}
	top := commit(9999, tips...)
	if _, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{top}); err != nil {
		t.Fatal(err)
	}
	key, blocks, region, _, err := store.DirBlocks(w.cold(), repo, nil)
	if err != nil || blocks < 20 {
		t.Fatalf("directory layer of %d blocks, %v: the test needs at least 20", blocks, err)
	}
	log := &rangeLog{Store: w.mem, key: key}
	svc := store.New(log, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithWarmLayerBytes(region-1), store.WithWarmChunkBlocks(32))
	got, err := svc.CommitWalk(t.Context(), repo, gitpack.Hash(top.Type, top.Data), 2000, 64<<20, nil)
	if err != nil || len(got) != 24*32+1 {
		t.Fatalf("walk: %d commits, %v", len(got), err)
	}
	if n, st := len(log.sizes), svc.CacheStats(); n > 6 || st.WalkBatchedNames == 0 {
		t.Errorf("a walk of a frontier of 32 commits made %d reads of a layer of %d blocks and looked up %d names together, want at most 6: the handle and a run of the missing blocks of each batch, not 8 single misses before a chunk", n, blocks, st.WalkBatchedNames)
	}
}
