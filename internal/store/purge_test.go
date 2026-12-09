package store_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/bucket/mem"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

type deletedIndex struct{ staleIndex }

func (deletedIndex) SwapManifest(context.Context, string, int64, []byte) (int64, error) {
	return 0, meta.ErrRepoDeleted
}

func TestAWriterThatMeetsTheTombstoneAtItsCommitDeletesItsObjects(t *testing.T) {
	t.Parallel()
	st := mem.New()
	svc := store.New(st, deletedIndex{})
	_, err := svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Blob, Data: []byte("x")}})
	if !errors.Is(err, meta.ErrRepoDeleted) {
		t.Fatalf("err = %v, want ErrRepoDeleted", err)
	}
	if keys, _ := st.List(t.Context(), "", "", 10); len(keys) != 0 {
		t.Fatalf("keys left: %v", keys)
	}
}

func TestPurgeDeletesEveryKeyOfTheRepoAndTheWorkspaceInPagesAndForgetEmptiesTheCaches(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for range 4 {
		w.push(3)
	}
	const id = "0123456789abcdef0123"
	if err := w.svc.PutOp(t.Context(), "ws1", store.OpOperation, id, []byte("op")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.svc.GetOp(t.Context(), "ws1", store.OpOperation, id); err != nil {
		t.Fatal(err)
	}
	if _, _, err := w.svc.Get(t.Context(), repo, w.have[0]); err != nil {
		t.Fatal(err)
	}
	if st := w.svc.CacheStats(); st.OpenPacks == 0 || st.IndexResident+st.HandleResident == 0 || w.svc.OpCacheUsed() == 0 {
		t.Fatalf("caches are empty before Forget: %+v", st)
	}
	w.svc.Forget(repo, []string{"ws1"})
	if st := w.svc.CacheStats(); st.OpenPacks != 0 || st.IndexResident != 0 || st.HandleResident != 0 || st.RangeCacheBytes != 0 || w.svc.OpCacheUsed() != 0 {
		t.Fatalf("caches hold entries after Forget: %+v", st)
	}
	var total, pages int
	for last, n := "", 1; n > 0; pages++ {
		var err error
		if last, n, err = w.svc.PurgeRepoKeys(t.Context(), repo, last, 2); err != nil {
			t.Fatal(err)
		}
		total += n
	}
	if total < 8 || pages < total/2 {
		t.Fatalf("purged %d keys in %d pages", total, pages)
	}
	left, _ := w.mem.List(t.Context(), "", "", 100)
	if len(left) != 1 || !strings.HasPrefix(left[0], "ops/ws1/") {
		t.Fatalf("keys left after the repo purge: %v", left)
	}
	if _, n, err := w.svc.PurgeOpKeys(t.Context(), "ws1", "", 10); err != nil || n != 1 {
		t.Fatalf("op purge = %d, %v", n, err)
	}
	if left, _ := w.mem.List(t.Context(), "", "", 100); len(left) != 0 {
		t.Fatalf("keys left: %v", left)
	}
}
