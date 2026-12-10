package store_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/npack"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta/sqlite"
)

func noise(seed uint64, n int) []byte {
	b := make([]byte, n)
	_, _ = rand.NewChaCha8([32]byte{byte(seed)}).Read(b)
	return b
}

func blob(data []byte) gitpack.Object { return gitpack.Object{Type: gitpack.Blob, Data: data} }

func chunkSet(data ...[]byte) map[gitpack.SHA]bool {
	out := map[gitpack.SHA]bool{}
	for _, d := range data {
		for c := 0; c < len(d); c += npack.ChunkSize {
			out[gitpack.Hash(gitpack.Blob, d[c:min(c+npack.ChunkSize, len(d))])] = true
		}
	}
	return out
}

func (w *world) putNative(objs []gitpack.Object, have map[gitpack.SHA]bool) midx.Entry {
	w.t.Helper()
	e, err := w.svc.PutNativeForTest(w.t.Context(), repo, objs, func(s gitpack.SHA) bool { return have[s] })
	if err != nil {
		w.t.Fatal(err)
	}
	return e
}

func (w *world) flip(key string, data []byte) {
	w.t.Helper()
	w.mem.mu.Lock()
	defer w.mem.mu.Unlock()
	for k, v := range w.mem.m {
		if strings.HasSuffix(k, key) {
			if i := bytes.Index(v, data); i >= 0 {
				v[i] ^= 0xff
				return
			}
		}
	}
	w.t.Fatal("no stored copy to damage")
}

func TestNativeLayersReadLikeGitLayers(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.push(8)
	big := noise(1, 2*npack.ChunkSize+100)
	shared := append(slices.Clone(big[:2*npack.ChunkSize]), noise(2, 300)...)
	ghost := append(noise(3, npack.ChunkSize), noise(4, 10)...)
	lost := ghost[npack.ChunkSize:]
	small, dup := noise(5, 64), fmt.Appendf(nil, "blob %d with some padding to give it weight", 1)
	first := w.putNative([]gitpack.Object{blob(big), blob(small), blob(dup)}, nil)
	w.push(8)
	for i := range 3 {
		w.putNative([]gitpack.Object{blob(noise(uint64(20+i), 50))}, nil)
	}
	tree := treeOf([]string{"a", "b"}, []gitpack.SHA{gitpack.Hash(gitpack.Blob, small), w.have[0]})
	w.putNative([]gitpack.Object{blob(shared), blob(ghost), {Type: gitpack.Tree, Data: tree}}, chunkSet(big[:2*npack.ChunkSize], lost))
	w.flip(first.Key, small)
	name := func(d []byte) gitpack.SHA { return gitpack.Hash(gitpack.Blob, d) }
	var absent gitpack.SHA
	absent[0] = 0x7f
	rd, err := w.cold().Reader(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	has, err := rd.Has(t.Context(), []gitpack.SHA{w.have[0], name(dup), name(shared), absent})
	if err != nil || !slices.Equal(has, []bool{true, true, true, false}) {
		t.Errorf("has = %v, %v", has, err)
	}
	for _, d := range [][]byte{big, shared, dup} {
		var asked int64
		if _, got, err := rd.GetSized(t.Context(), name(d), func(n int64) error { asked = n; return nil }); err != nil || !bytes.Equal(got, d) || asked != int64(len(d)) {
			t.Errorf("a native blob of %d bytes: %d bytes, footprint %d, %v", len(d), len(got), asked, err)
		}
	}
	for want, sha := range map[error]gitpack.SHA{store.ErrInvalid: name(ghost), store.ErrNotFound: absent} {
		if _, _, err := rd.Get(t.Context(), sha); !errors.Is(err, want) {
			t.Errorf("get: %v, want %v", err, want)
		}
	}
	if _, _, err := rd.Get(t.Context(), name(small)); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("a damaged native record: %v, want ErrInvalid", err)
	}
	n, rc, err := rd.OpenBlob(t.Context(), name(shared), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(rc); err != nil || n != int64(len(shared)) || !bytes.Equal(got, shared) {
		t.Errorf("a stream of a native blob: %d, %v", n, err)
	}
	var copied []gitpack.SHA
	err = rd.Copy(t.Context(), []gitpack.SHA{w.have[0], name(big), w.have[12]}, 0, nil, func(sha gitpack.SHA, _ *gitpack.Raw) error {
		copied = append(copied, sha)
		return nil
	})
	if err != nil || len(copied) != 3 || !slices.Contains(copied, name(big)) {
		t.Errorf("copy of a mixed list: %v, %v", copied, err)
	}
	trees, err := w.cold().TreeBulk(t.Context(), repo, gitpack.Hash(gitpack.Tree, tree), 10, func(int64) error { return nil })
	if err != nil || len(trees) != 1 || trees[0].Entries[0].Size != 64 || trees[0].Entries[1].Size != int64(len(dup)) {
		t.Errorf("a native tree with sizes: %+v, %v", trees, err)
	}
}

func TestMaintenanceCompactsNativeLayersAcrossGitLayers(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var natives []midx.Entry
	for i := range 12 {
		w.push(4)
		if i%4 == 0 {
			natives = append(natives, w.putNative([]gitpack.Object{blob(noise(uint64(10+i), 100))}, nil))
		}
	}
	packs := func() (n int) {
		for _, e := range w.manifest().Layers {
			n += e.NPacks
		}
		return n
	}
	beforePacks := packs()
	if err := w.svc.Maintain(t.Context(), repo); err != nil {
		t.Fatal(err)
	}
	m := w.manifest()
	var kept []midx.Entry
	for _, e := range m.Layers {
		if e.IsNative() {
			kept = append(kept, e)
		}
	}
	if after := packs(); after >= beforePacks || len(kept) != 1 || kept[0].Objects != len(natives) {
		t.Errorf("%d packs before, %d after; native layers %v, want the %d native files compacted into one", beforePacks, after, kept, len(natives))
	}
	if st := w.svc.MaintStats(); st.NativeLayersMax != 1 || st.NativeLayersSum != 1 {
		t.Errorf("native layers seen by maintenance: max %d, sum %d, want 1", st.NativeLayersMax, st.NativeLayersSum)
	}
	if rs := w.svc.NativeRepos(); len(rs) != 1 || rs[0].Repo != repo.String() || rs[0].TailBytes != kept[0].Size {
		t.Errorf("native tail by repository %+v, want %d bytes for %s", rs, kept[0].Size, repo)
	}
	if store.ForgetRepo(w.svc, repo); w.svc.MaintStats().NativeLayersSum != 0 || len(w.svc.NativeRepos()) != 0 {
		t.Errorf("a forgotten repository still counts %d native layers, %+v", w.svc.MaintStats().NativeLayersSum, w.svc.NativeRepos())
	}
	w.reachable(w.cold())
	for i, e := range natives {
		if _, _, err := w.cold().Get(t.Context(), repo, gitpack.Hash(gitpack.Blob, noise(uint64(10+4*i), 100))); err != nil {
			t.Errorf("native layer %s after maintenance: %v", e.Key, err)
		}
	}
}

type heldNative struct {
	bucket.Store
	release chan struct{}
	waiting atomic.Int64
}

func (b *heldNative) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.HasSuffix(key, ".npack") {
		b.waiting.Add(1)
		<-b.release
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func TestNativeLayersLoadInsideTheLeastReadBudget(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	repos := make([]store.Repo, 64)
	datas := make([][]byte, len(repos))
	for i := range repos {
		repos[i] = store.Repo{Prefix: "native", Path: fmt.Sprintf("repo_%d", i)}
		datas[i] = noise(uint64(i), 40<<10)
		if _, err := w.svc.PutNativeForTest(t.Context(), repos[i], []gitpack.Object{blob(datas[i])}, nil); err != nil {
			t.Fatal(err)
		}
	}
	synctest.Test(t, func(t *testing.T) {
		held := &heldNative{Store: w.mem, release: make(chan struct{})}
		svc := store.New(held, w.meta, store.WithReadBudget(store.MinReadBudget))
		errs := make(chan error, len(repos))
		for i, r := range repos {
			go func() {
				_, d, err := svc.Get(t.Context(), r, gitpack.Hash(gitpack.Blob, datas[i]))
				if err == nil && !bytes.Equal(d, datas[i]) {
					err = errors.New("wrong bytes")
				}
				errs <- err
			}()
		}
		synctest.Wait()
		if n := held.waiting.Load(); n != store.MinReadBudget/(3*npack.OpenRead) {
			t.Errorf("%d reads wait inside the budget, want %d", n, store.MinReadBudget/(3*npack.OpenRead))
		}
		close(held.release)
		for range repos {
			if err := <-errs; err != nil {
				t.Error(err)
			}
		}
	})
}

func TestNativeLayerLoadsWaitForTheirShareOfTheLoadBudget(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	repos := make([]store.Repo, 4)
	for i := range repos {
		repos[i] = store.Repo{Prefix: "native", Path: fmt.Sprintf("repo_%d", i)}
		if _, err := w.svc.PutNativeForTest(t.Context(), repos[i], []gitpack.Object{blob(noise(uint64(i), 100))}, nil); err != nil {
			t.Fatal(err)
		}
	}
	for budget, want := range map[int64]int64{store.NativeFixedBytes + 16<<10: 1, 2 * store.NativeFixedBytes: 2} {
		synctest.Test(t, func(t *testing.T) {
			held := &heldNative{Store: w.mem, release: make(chan struct{})}
			svc := store.New(held, w.meta)
			svc.SetNativeLoadBudgetForTest(budget)
			done := make(chan error, len(repos))
			for i, r := range repos {
				go func() {
					_, _, err := svc.Get(t.Context(), r, gitpack.Hash(gitpack.Blob, noise(uint64(i), 100)))
					done <- err
				}()
			}
			synctest.Wait()
			if n := held.waiting.Load(); n != want {
				t.Errorf("budget %d: %d loads read at once, want %d", budget, n, want)
			}
			close(held.release)
			for range repos {
				if err := <-done; err != nil {
					t.Error(err)
				}
			}
		})
	}
}

func TestANativeLayerOverTheLoadBudgetIsRefused(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	data := noise(9, 100)
	w.putNative([]gitpack.Object{blob(data)}, nil)
	svc := w.cold()
	svc.SetNativeLoadBudgetForTest(store.NativeFixedBytes)
	if _, _, err := svc.Get(t.Context(), repo, gitpack.Hash(gitpack.Blob, data)); !errors.Is(err, store.ErrTooLarge) {
		t.Errorf("a layer whose index passes the load budget: %v, want ErrTooLarge", err)
	}
}

func TestNativeReposListsTheRepositoriesWithNativeLayers(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.push(4)
	other := store.Repo{Prefix: "native", Path: "repo_n"}
	if _, err := w.svc.PutNativeForTest(t.Context(), other, []gitpack.Object{blob([]byte("x"))}, nil); err != nil {
		t.Fatal(err)
	}
	got, err := store.NativeRepos(t.Context(), w.meta)
	if err != nil || !slices.Equal(got, []store.NativeRepo{{Repo: other.String(), Layers: 1}}) {
		t.Errorf("native repos = %v, %v", got, err)
	}
	empty, err := sqlite.Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = empty.Close() })
	if got, err := store.NativeRepos(t.Context(), empty); err != nil || len(got) != 0 {
		t.Errorf("native repos of an empty store = %v, %v", got, err)
	}
}

func TestCollectingANativeFileDropsItsRanges(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	data := noise(7, 100)
	e := w.putNative([]gitpack.Object{blob(data)}, nil)
	if _, _, err := w.svc.Get(t.Context(), repo, gitpack.Hash(gitpack.Blob, data)); err != nil {
		t.Fatal(err)
	}
	if err := w.svc.Maintain(t.Context(), repo); err != nil {
		t.Fatal(err)
	}
	if st := w.svc.CacheStats(); st.RangeCacheBytes == 0 {
		t.Fatal("the read cached no range")
	}
	row, err := w.meta.Manifest(t.Context(), repo.String())
	if err != nil {
		t.Fatal(err)
	}
	body, err := midx.Manifest{Version: 1}.Encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.meta.SwapManifest(t.Context(), repo.String(), row.Generation, body); err != nil {
		t.Fatal(err)
	}
	if err := w.meta.RetireFiles(t.Context(), repo.String(), []string{e.Key}, w.clock.Now()); err != nil {
		t.Fatal(err)
	}
	w.clock.Advance(grace + time.Minute)
	if err := w.svc.Maintain(t.Context(), repo); err != nil {
		t.Fatal(err)
	}
	if st := w.svc.MaintStats(); st.Repos != 1 || st.NativeLayersMax != 0 {
		t.Errorf("a repository with no native layer left counts %d of them", st.NativeLayersMax)
	}
	if rs := w.svc.NativeRepos(); len(rs) != 1 || rs[0].TailBytes != 0 {
		t.Errorf("native series of a repository with no native layer left %+v, want one with 0 tail bytes", rs)
	}
	if st := w.svc.CacheStats(); st.RangeCacheBytes != 0 || len(w.mem.keys()) != 0 {
		t.Errorf("after the collection: %d bytes of ranges, files %v", st.RangeCacheBytes, w.mem.keys())
	}
}
