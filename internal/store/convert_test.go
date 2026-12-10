package store_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/npack"
	"go.majorcontext.com/motte/internal/store"
)

func convertWorld(t *testing.T, layers int) (*world, *store.Service, [][]gitpack.Object) {
	t.Helper()
	w := newWorld(t)
	svc := store.New(w.mem, w.meta, store.WithNativeConvert(true))
	store.SetConvertForTest(svc, 4, 2)
	var parent string
	var all [][]gitpack.Object
	for i := range layers {
		b := blob(noise(uint64(i), 3000))
		bsha := gitpack.Hash(gitpack.Blob, b.Data)
		tree := gitpack.Object{Type: gitpack.Tree, Data: append([]byte("100644 f\x00"), bsha[:]...)}
		c := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\n%sauthor a <a@b> %d +0000\ncommitter a <a@b> %d +0000\n\nc%d\n", gitpack.Hash(gitpack.Tree, tree.Data), parent, i, i, i)}
		parent = fmt.Sprintf("parent %s\n", gitpack.Hash(c.Type, c.Data))
		objs := []gitpack.Object{b, tree, c}
		if _, err := svc.PutNativeForTest(t.Context(), repo, objs, nil); err != nil {
			t.Fatal(err)
		}
		all = append(all, objs)
	}
	return w, svc, all
}

func countClass(t *testing.T, svc *store.Service, class string) int {
	t.Helper()
	classes, err := store.LayerClasses(svc, repo)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, c := range classes {
		if c == class {
			n++
		}
	}
	return n
}

func TestAConversionRewritesTheOldestNativeLayersAsGitLayersAndKeepsEveryObject(t *testing.T) {
	t.Parallel()
	_, svc, all := convertWorld(t, 5)
	if did, err := store.ConvertForTest(t.Context(), svc, repo, 0); err != nil || !did {
		t.Fatalf("conversion of 5 native layers over a high mark of 4: %v, %v", did, err)
	}
	if n, m, b := countClass(t, svc, midx.ClassNative), countClass(t, svc, midx.ClassMeta), countClass(t, svc, midx.ClassBlob); n != 2 || m != 1 || b != 1 {
		t.Errorf("layers after a conversion: %d native, %d meta, %d blob; want 2, 1 and 1", n, m, b)
	}
	for _, objs := range all {
		for _, o := range objs {
			if ty, d, err := svc.Get(t.Context(), repo, gitpack.Hash(o.Type, o.Data)); err != nil || ty != o.Type || !bytes.Equal(d, o.Data) {
				t.Fatalf("object %v after a conversion: %v", o.Type, err)
			}
		}
	}
	st := svc.NativeStats()
	if st.Conversions != 1 || st.ConvertMeta == 0 || st.ConvertBlob == 0 || st.ConvertDiscards != 0 {
		t.Errorf("stats %+v, want one conversion with meta and blob bytes", st)
	}
	if did, err := store.ConvertForTest(t.Context(), svc, repo, 0); err != nil || did {
		t.Errorf("a conversion under the high mark: %v, %v; want none", did, err)
	}
	off := store.New(nil, nil)
	if did, err := store.ConvertForTest(t.Context(), off, repo, 0); err != nil || did {
		t.Errorf("a conversion without the flag: %v, %v; want none", did, err)
	}
}

func TestAConversionTakesTheRunAfterADamagedLayer(t *testing.T) {
	t.Parallel()
	w, svc, all := convertWorld(t, 5)
	w.flip(".npack", all[1][0].Data[:64])
	if _, err := store.ConvertForTest(t.Context(), svc, repo, 0); err == nil {
		t.Fatal("a conversion read a damaged native layer without an error")
	}
	if did, err := store.ConvertForTest(t.Context(), svc, repo, 0); err != nil || !did {
		t.Fatalf("the conversion after the damaged layer: %v, %v", did, err)
	}
	if n := countClass(t, svc, midx.ClassNative); n != 4 || svc.NativeStats().ConvertBarriers != 1 {
		t.Errorf("%d native layers and %d barrier starts, want 4 (the run newer than the damaged layer converted) and 1", n, svc.NativeStats().ConvertBarriers)
	}
}

func TestAConversionMovesAnObjectOverTheObjectLimitToAPackOfItsOwn(t *testing.T) {
	t.Parallel()
	_, svc, _ := convertWorld(t, 4)
	big := blob(append(bytes.Repeat(noise(9, npack.ChunkSize), gitpack.MaxObjectBytes/npack.ChunkSize), 1))
	if _, err := svc.PutNativeForTest(t.Context(), repo, []gitpack.Object{big}, nil); err != nil {
		t.Fatal(err)
	}
	store.SetConvertForTest(svc, 5, 0)
	if did, err := store.ConvertForTest(t.Context(), svc, repo, 0); err != nil || !did {
		t.Fatalf("conversion with a large blob: %v, %v", did, err)
	}
	if n := countClass(t, svc, midx.ClassLarge); n != 1 {
		t.Fatalf("%d large layers, want 1", n)
	}
	size, rc, err := svc.OpenBlob(t.Context(), repo, gitpack.Hash(big.Type, big.Data), func(int64) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	if got, err := io.ReadAll(rc); err != nil || size != int64(len(big.Data)) || !bytes.Equal(got, big.Data) {
		t.Errorf("the large blob after a conversion: %d bytes, %v", size, err)
	}
}

func TestAConversionRefusesANativeFileThatNeedsTheChunksOfAnotherFile(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	svc := store.New(w.mem, w.meta, store.WithNativeConvert(true))
	store.SetConvertForTest(svc, 3, 1)
	big := noise(7, 3*npack.ChunkSize)
	if _, err := svc.PutNativeForTest(t.Context(), repo, []gitpack.Object{blob(big)}, nil); err != nil {
		t.Fatal(err)
	}
	shared := append(slices.Clone(big), 1)
	have := chunkSet(big)
	for _, objs := range [][]gitpack.Object{{blob(shared)}, {blob([]byte("newest"))}} {
		if _, err := svc.PutNativeForTest(t.Context(), repo, objs, func(s gitpack.SHA) bool { return have[s] }); err != nil {
			t.Fatal(err)
		}
	}
	store.SetConvertForTest(svc, 3, 2)
	if did, err := store.ConvertForTest(t.Context(), svc, repo, 0); err != nil || did {
		t.Fatalf("a conversion of the file whose chunks a newer native file needs: %v, %v; want none", did, err)
	}
	if _, d, err := svc.Get(t.Context(), repo, gitpack.Hash(gitpack.Blob, shared)); err != nil || !bytes.Equal(d, shared) {
		t.Fatalf("the newer object after a refused conversion: %v", err)
	}
	store.SetConvertForTest(svc, 3, 1)
	if _, err := store.ConvertForTest(t.Context(), svc, repo, 0); err == nil {
		t.Fatal("a conversion took a file whose chunks are in another file")
	}
	if n := countClass(t, svc, midx.ClassNative); n != 3 || svc.NativeStats().ConvertBarriers != 1 {
		t.Errorf("%d native layers and %d barriers after refused conversions, want 3 and 1", n, svc.NativeStats().ConvertBarriers)
	}
}

func TestAConversionGoesOnFromTheHighMarkToTheLowMark(t *testing.T) {
	t.Parallel()
	_, svc, _ := convertWorld(t, 5)
	for _, want := range []int{4, 3, 2, 2} {
		if _, err := store.ConvertForTest(t.Context(), svc, repo, 1); err != nil {
			t.Fatal(err)
		}
		if n := countClass(t, svc, midx.ClassNative); n != want {
			t.Fatalf("%d native layers after a conversion of one layer, want %d", n, want)
		}
	}
}

func TestAConversionMakesALayerWhoseLargeObjectFailsToStreamABarrier(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	svc := store.New(w.mem, w.meta, store.WithNativeConvert(true))
	store.SetConvertForTest(svc, 3, 1)
	chunk := noise(11, npack.ChunkSize)
	big := blob(append(bytes.Repeat(chunk, gitpack.MaxObjectBytes/npack.ChunkSize), 1))
	old, err := svc.PutNativeForTest(t.Context(), repo, []gitpack.Object{big}, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range []gitpack.Object{blob(chunk), blob([]byte("newest"))} {
		if _, err := svc.PutNativeForTest(t.Context(), repo, []gitpack.Object{o}, nil); err != nil {
			t.Fatal(err)
		}
	}
	w.flip(old.Key, chunk[:64])
	if _, err := store.ConvertForTest(t.Context(), svc, repo, 0); err == nil {
		t.Fatal("a conversion streamed a damaged chunk without an error")
	}
	if did, err := store.ConvertForTest(t.Context(), svc, repo, 0); err != nil || !did {
		t.Fatalf("the conversion after the damaged layer: %v, %v", did, err)
	}
	if n := countClass(t, svc, midx.ClassNative); n != 2 || svc.NativeStats().ConvertBarriers != 1 {
		t.Errorf("%d native layers and %d barriers, want 2 and 1", n, svc.NativeStats().ConvertBarriers)
	}
}

func TestAConversionWritesAGitLayerOfEachClassForEachPart(t *testing.T) {
	t.Parallel()
	_, svc, all := convertWorld(t, 5)
	store.SetConvertPartForTest(svc, 4000)
	if did, err := store.ConvertForTest(t.Context(), svc, repo, 0); err != nil || !did {
		t.Fatalf("conversion in parts: %v, %v", did, err)
	}
	if n, m, b := countClass(t, svc, midx.ClassNative), countClass(t, svc, midx.ClassMeta), countClass(t, svc, midx.ClassBlob); n != 2 || m != 3 || b != 3 {
		t.Errorf("layers after a conversion in parts of one layer: %d native, %d meta, %d blob; want 2, 3 and 3", n, m, b)
	}
	for _, objs := range all {
		for _, o := range objs {
			if ty, d, err := svc.Get(t.Context(), repo, gitpack.Hash(o.Type, o.Data)); err != nil || ty != o.Type || !bytes.Equal(d, o.Data) {
				t.Fatalf("object %v after a conversion in parts: %v", o.Type, err)
			}
		}
	}
}

func TestAConversionCountsTheBytesOfLargeObjectsInItsBudget(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	svc := store.New(w.mem, w.meta, store.WithNativeConvert(true))
	big := blob(append(bytes.Repeat(noise(13, npack.ChunkSize), gitpack.MaxObjectBytes/npack.ChunkSize), 1))
	for _, o := range []gitpack.Object{big, blob([]byte("a")), blob([]byte("b")), blob([]byte("c")), blob([]byte("d"))} {
		if _, err := svc.PutNativeForTest(t.Context(), repo, []gitpack.Object{o}, nil); err != nil {
			t.Fatal(err)
		}
	}
	store.SetConvertForTest(svc, 5, 2)
	if did, err := store.ConvertForTest(t.Context(), svc, repo, 4<<20); err != nil || !did {
		t.Fatalf("conversion with a large blob: %v, %v", did, err)
	}
	if n := countClass(t, svc, midx.ClassNative); n != 4 {
		t.Errorf("%d native layers after a conversion over a budget of 4 MiB, want 4: the large blob fills the budget", n)
	}
}

type recordGate struct {
	bucket.Store
	reading chan struct{}
	creates atomic.Int64
}

func (g *recordGate) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if off == 16 && strings.HasSuffix(key, ".npack") {
		g.reading <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return g.Store.GetRange(ctx, key, off, n)
}

func (g *recordGate) Create(ctx context.Context, key string, data []byte) (bool, error) {
	g.creates.Add(1)
	return g.Store.Create(ctx, key, data)
}

func TestAConversionCutWhileItReadsItsFirstPartIsACutBeforeItsWrites(t *testing.T) {
	t.Parallel()
	w, _, _ := convertWorld(t, 5)
	gate := &recordGate{Store: w.mem, reading: make(chan struct{}, 1)}
	svc := store.New(gate, w.meta, store.WithNativeConvert(true), store.WithClock(w.clock))
	store.SetConvertForTest(svc, 4, 2)
	trap := w.clock.Trap().AfterFunc()
	type out struct {
		did, cut bool
		err      error
	}
	done := make(chan out, 1)
	go func() {
		did, cut, err := store.ConvertStepForTest(t.Context(), svc, repo, 10*time.Second)
		done <- out{did, cut, err}
	}()
	trap.MustWait(t.Context()).MustRelease(t.Context())
	trap.Close()
	<-gate.reading
	w.clock.Advance(10 * time.Second).MustWait(t.Context())
	got := <-done
	if got.did || !got.cut || got.err == nil {
		t.Errorf("did %v, cut before writes %v, error %v; want a cut before the writes", got.did, got.cut, got.err)
	}
	if n := gate.creates.Load(); n != 0 || countClass(t, svc, midx.ClassNative) != 5 {
		t.Errorf("%d uploads and %d native layers after a cut in the first part, want 0 and 5", n, countClass(t, svc, midx.ClassNative))
	}
}
