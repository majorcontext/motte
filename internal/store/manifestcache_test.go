package store_test

import (
	"testing"

	"go.majorcontext.com/motte/internal/bucket/mem"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

func TestViewsAtOneGenerationDecodeTheManifestOnceAndASwapByAnotherServiceIsSeen(t *testing.T) {
	t.Parallel()
	b, idx := mem.New(), &memIndex{}
	one, two := store.New(b, idx), store.New(b, idx)
	blob := func(s string) gitpack.Object { return gitpack.Object{Type: gitpack.Blob, Data: []byte(s)} }
	shas, err := one.PutObjects(t.Context(), repo, []gitpack.Object{blob("a")})
	if err != nil {
		t.Fatal(err)
	}
	one.WaitKept()
	for range 5 {
		if _, err := two.Has(t.Context(), repo, shas); err != nil {
			t.Fatal(err)
		}
	}
	if n := two.ManifestDecodes(); n != 1 {
		t.Fatalf("5 views at one generation decoded the manifest %d times, want 1", n)
	}
	next, err := one.PutObjects(t.Context(), repo, []gitpack.Object{blob("b")})
	if err != nil {
		t.Fatal(err)
	}
	one.WaitKept()
	if has, err := two.Has(t.Context(), repo, next); err != nil || !has[0] || two.ManifestDecodes() != 2 {
		t.Fatalf("view after a swap by another service: %v %v, %d decodes, want the new object and 2 decodes", has, err, two.ManifestDecodes())
	}
}

func TestAViewReportsTheSizeOfTheManifestOnTheRequestSpan(t *testing.T) {
	t.Parallel()
	svc := store.New(mem.New(), &memIndex{})
	if _, err := svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Blob, Data: []byte("a")}}); err != nil {
		t.Fatal(err)
	}
	svc.WaitKept()
	ctx, st := store.WithStats(t.Context())
	if _, err := svc.Has(ctx, repo, []gitpack.SHA{{}}); err != nil {
		t.Fatal(err)
	}
	if st.ManifestBytes.Load() == 0 || st.ManifestPacks.Load() != 1 {
		t.Fatalf("manifest_bytes %d, manifest_packs %d, want bytes above 0 and 1 pack", st.ManifestBytes.Load(), st.ManifestPacks.Load())
	}
}

func TestAPutReportsItsHeldCheckOnTheRequestSpan(t *testing.T) {
	t.Parallel()
	svc := store.New(mem.New(), &memIndex{})
	put := func(data string) *store.Stats {
		ctx, st := store.WithStats(t.Context())
		if _, err := svc.PutObjects(ctx, repo, []gitpack.Object{{Type: gitpack.Blob, Data: []byte(data)}}); err != nil {
			t.Fatal(err)
		}
		svc.WaitKept()
		return st
	}
	if st := put("a"); st.HeldChecked.Load() != 1 || st.HeldAll.Load() != 0 {
		t.Errorf("new object: checked %d, held %d, want 1 and 0", st.HeldChecked.Load(), st.HeldAll.Load())
	}
	if st := put("a"); st.HeldChecked.Load() != 1 || st.HeldAll.Load() != 1 {
		t.Errorf("held object: checked %d, held %d, want 1 and 1", st.HeldChecked.Load(), st.HeldAll.Load())
	}
}

func TestAViewOfAnEmptyManifestStillReportsItsSize(t *testing.T) {
	t.Parallel()
	idx := &memIndex{}
	if _, err := idx.SwapManifest(t.Context(), repo.String(), 0, []byte{}); err != nil {
		t.Fatal(err)
	}
	ctx, st := store.WithStats(t.Context())
	if _, err := store.New(mem.New(), idx).Has(ctx, repo, []gitpack.SHA{{}}); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, kv := range st.Attrs() {
		got[string(kv.Key)] = kv.Value.AsInt64()
	}
	for _, k := range []string{"manifest_bytes", "manifest_packs"} {
		if v, ok := got[k]; !ok || v != 0 {
			t.Errorf("%s = %d, present %v, want present and 0", k, v, ok)
		}
	}
}
