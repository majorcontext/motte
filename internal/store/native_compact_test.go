package store_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/npack"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

func nativeKeys(w *world) map[string]bool {
	w.mem.mu.Lock()
	defer w.mem.mu.Unlock()
	out := map[string]bool{}
	for k := range w.mem.m {
		if strings.HasSuffix(k, ".npack") {
			out[k] = true
		}
	}
	return out
}

func nativeLayers(m midx.Manifest) (n int) {
	for _, e := range m.Layers {
		if e.IsNative() {
			n++
		}
	}
	return n
}

func TestACompactedNativeLayerKeepsEveryAnswer(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	history, shas := commitObjects("c", 300)
	tree := gitpack.Object{Type: gitpack.Tree}
	big := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\nparent %s\ncommitter a <a@x> 9 +0000\n\n%s", gitpack.Hash(gitpack.Tree, nil), shas[299], noise(3, 1200<<10))}
	dup := blob([]byte("in two native files"))
	w.putNative(append(history[200:], tree, dup), nil)
	w.push(4)
	w.putNative(append(history[100:200], dup), nil)
	w.putNative(append(history[:100], big), nil)
	before := nativeKeys(w)
	if err := w.svc.Maintain(t.Context(), repo); err != nil {
		t.Fatal(err)
	}
	m := w.manifest()
	if nativeLayers(m) != 1 {
		t.Fatalf("%d native layers after maintenance, want 1", nativeLayers(m))
	}
	tip := gitpack.Hash(big.Type, big.Data)
	check := func(when string) {
		svc := w.cold()
		got, err := svc.CommitWalk(t.Context(), repo, tip, 301, 64<<20, nil)
		if err != nil || len(got) != 301 || got[300].SHA != shas[0] || svc.NativeStats().Corruptions != 0 {
			t.Fatalf("%s: a walk of %d commits, %v, %d corruptions", when, len(got), err, svc.NativeStats().Corruptions)
		}
		if _, d, err := svc.Get(t.Context(), repo, gitpack.Hash(dup.Type, dup.Data)); err != nil || string(d) != string(dup.Data) {
			t.Fatalf("%s: the duplicate blob: %v", when, err)
		}
	}
	check("after the compaction")
	for _, e := range m.Layers {
		if e.IsNative() && e.Objects != 300+5 {
			t.Errorf("the output holds %d objects, want 305 (300 commits, the tree, one copy of the duplicate, the large commit and its two chunks)", e.Objects)
		}
	}
	w.clock.Advance(grace + time.Minute)
	if err := w.svc.Maintain(t.Context(), repo); err != nil {
		t.Fatal(err)
	}
	for k := range before {
		if nativeKeys(w)[k] {
			t.Errorf("input %s is still in the bucket after the grace", k)
		}
	}
	check("after the collection")
}

func TestADamagedNativeLayerIsABarrier(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	data, other := noise(5, 2<<20), noise(6, npack.ChunkSize)
	w.putNative([]gitpack.Object{blob(data)}, nil)
	recipe := blob(append(other, data[:npack.ChunkSize]...))
	small := blob(noise(8, 3<<19))
	b := w.putNative([]gitpack.Object{recipe, small}, chunkSet(data))
	w.putNative([]gitpack.Object{blob(noise(7, 3<<19))}, nil)
	w.mem.mu.Lock()
	var f []byte
	for k, v := range w.mem.m {
		if strings.HasSuffix(k, "/"+b.Key) {
			f = v
		}
	}
	p, err := npack.Open(t.Context(), npack.Bytes(f), sha256.Sum256(f[len(f)-npack.TrailerSize:]), npack.Options{})
	if err != nil {
		w.mem.mu.Unlock()
		t.Fatal(err)
	}
	e, _, _ := p.Lookup(t.Context(), gitpack.Hash(small.Type, small.Data))
	f[e.Offset] ^= 0xff
	w.mem.mu.Unlock()
	for range 2 {
		_ = w.svc.Maintain(t.Context(), repo)
	}
	if n := nativeLayers(w.manifest()); n != 3 || w.svc.NativeStats().Corruptions != 1 {
		t.Errorf("%d native layers, %d corruptions; want the 3 layers kept and the damage counted once", n, w.svc.NativeStats().Corruptions)
	}
	if rs := w.svc.NativeRepos(); len(rs) != 1 || rs[0].Repo != repo.String() || rs[0].Corruptions != 1 {
		t.Errorf("native counters by repository %+v, want the damage counted once for the repository", rs)
	}
	if store.ForgetRepo(w.svc, repo); len(w.svc.NativeRepos()) != 0 {
		t.Errorf("a forgotten repository keeps its native counters: %+v", w.svc.NativeRepos())
	}
	if _, d, err := w.cold().Get(t.Context(), repo, gitpack.Hash(recipe.Type, recipe.Data)); err != nil || string(d) != string(recipe.Data) {
		t.Errorf("the object whose later chunk is in the oldest layer: %v", err)
	}
}

type goneIndex struct {
	store.PackIndex
	gone *atomic.Bool
}

func (g goneIndex) SwapManifest(ctx context.Context, repo string, gen int64, body []byte) (int64, error) {
	if g.gone.Load() {
		return 0, meta.ErrRepoDeleted
	}
	return g.PackIndex.SwapManifest(ctx, repo, gen, body)
}

func TestANativeCompactionThatMeetsTheTombstoneDeletesItsOutput(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var gone atomic.Bool
	svc := store.New(w.mem, goneIndex{w.meta, &gone}, store.WithClock(w.clock), store.WithGrace(grace), store.WithNativeWrites(func(store.Repo) bool { return true }))
	for i := range 3 {
		if _, err := svc.PutObjects(t.Context(), repo, []gitpack.Object{blob(fmt.Appendf(nil, "blob %d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	before := nativeKeys(w)
	gone.Store(true)
	_ = svc.Maintain(t.Context(), repo)
	if after := nativeKeys(w); len(after) != len(before) {
		t.Errorf("%d native files before the pass, %d after: the output of a refused swap must be deleted", len(before), len(after))
	}
}

func TestADamagedNewerLayerDoesNotStopAnOlderRun(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	large := blob(noise(9, 3<<19))
	w.putNative([]gitpack.Object{blob(noise(10, 3<<19))}, nil)
	w.putNative([]gitpack.Object{large}, nil)
	n := w.putNative([]gitpack.Object{blob(noise(11, 3<<19))}, nil)
	w.mem.mu.Lock()
	for k, v := range w.mem.m {
		if strings.HasSuffix(k, "/"+n.Key) {
			v[len(v)-1] ^= 0xff
		}
	}
	w.mem.mu.Unlock()
	for range 3 {
		_ = w.svc.Maintain(t.Context(), repo)
	}
	if got := nativeLayers(w.manifest()); got != 2 || w.svc.NativeStats().Corruptions != 1 {
		t.Errorf("%d native layers, %d corruptions; want the two older files compacted and the damaged newest counted once", got, w.svc.NativeStats().Corruptions)
	}
}
