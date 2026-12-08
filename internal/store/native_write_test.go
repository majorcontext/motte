package store_test

import (
	"bytes"
	"context"
	"crypto/sha1"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/store"
)

func thinPack(base gitpack.SHA, baseLen int, result []byte) []byte {
	pack := append([]byte("PACK\x00\x00\x00\x02\x00\x00\x00\x01"), entryBytes(7, base[:], insertDelta(baseLen, result))...)
	sum := sha1.Sum(pack)
	return append(pack, sum[:]...)
}

func TestWritesGoNativeForTheSelectedRepositories(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	other := store.Repo{Prefix: "native", Path: "repo_git"}
	svc := store.New(w.mem, w.meta, store.WithNativeWrites(func(r store.Repo) bool { return r == repo }))
	small := []byte(strings.Repeat("compressible line\n", 64))
	objs := []gitpack.Object{blob(noise(1, 3<<20+5)), blob(small), blob(small), {Type: gitpack.Tree, Data: nil}}
	_, _, want := gitpack.Build(objs)
	for _, r := range []store.Repo{repo, other} {
		names, err := svc.PutObjects(t.Context(), r, objs)
		if err != nil || !slices.Equal(names, want) {
			t.Fatalf("%s: names %v, %v", r, names, err)
		}
	}
	result := []byte("rebuilt from a base that only a native layer holds")
	if err := svc.ReceivePack(t.Context(), repo, thinPack(want[1], len(small), result), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PutObjects(t.Context(), repo, objs[1:2]); err != nil {
		t.Fatal(err)
	}
	if got := [][]string{w.classes(repo), w.classes(other)}; !slices.Equal(got[0], []string{"n", "n"}) || !slices.Equal(got[1], []string{""}) {
		t.Errorf("layer classes of the selected and the other repository: %q", got)
	}
	cold := w.cold()
	rd, err := cold.Reader(t.Context(), repo)
	for i, o := range append(objs, blob(result)) {
		if _, got, err := rd.Get(t.Context(), gitpack.Hash(o.Type, o.Data)); err != nil || !bytes.Equal(got, o.Data) {
			t.Errorf("cold read %d: %d bytes, %v", i, len(got), err)
		}
	}
	whole := 0
	err = errors.Join(err, rd.Copy(t.Context(), want[1:2], 0, nil, func(_ gitpack.SHA, raw *gitpack.Raw) error {
		if raw == nil {
			whole++
		}
		return nil
	}))
	if err != nil || whole != 1 {
		t.Errorf("a native object copies whole: %d, %v", whole, err)
	}
	if _, err := cold.PutObjects(t.Context(), repo, []gitpack.Object{blob([]byte("off"))}); err != nil {
		t.Fatal(err)
	}
	if got := w.classes(repo); !slices.Equal(got, []string{"n", "n", ""}) {
		t.Errorf("layer classes with the option off: %q", got)
	}
}

type swapGate struct {
	store.PackIndex
	first   sync.Once
	arrived *sync.WaitGroup
}

func (g *swapGate) SwapManifest(ctx context.Context, repo string, expect int64, body []byte) (int64, error) {
	g.first.Do(func() { g.arrived.Done(); g.arrived.Wait() })
	return g.PackIndex.SwapManifest(ctx, repo, expect, body)
}

func TestTheNativeCapHoldsForConcurrentWriters(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.putNative([]gitpack.Object{blob([]byte("one"))}, nil)
	w.putNative([]gitpack.Object{blob([]byte("two"))}, nil)
	var arrived sync.WaitGroup
	arrived.Add(2)
	svcs := make([]*store.Service, 2)
	for i := range svcs {
		svcs[i] = store.New(w.mem, &swapGate{PackIndex: w.meta, arrived: &arrived}, store.WithClock(w.clock),
			store.WithGrace(grace), store.WithNativeWrites(func(store.Repo) bool { return true }))
		svcs[i].SetNativeCapForTest(3)
	}
	var wg sync.WaitGroup
	for i, svc := range svcs {
		wg.Go(func() {
			if _, err := svc.PutObjects(t.Context(), repo, []gitpack.Object{blob(noise(uint64(30+i), 64))}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if got := w.classes(); len(got) != 4 || strings.Count(strings.Join(got, ","), "n") != 3 {
		t.Errorf("layer classes %q, want 3 native and 1 git", got)
	}
	conflicts := svcs[0].MaintStats().ManifestConflicts[0] + svcs[1].MaintStats().ManifestConflicts[0]
	retired, err := w.meta.RetiredFiles(t.Context(), repo.String(), w.clock.Now(), time.Time{}, 10)
	if err != nil || conflicts < 1 || len(retired) != 1 || !strings.HasSuffix(retired[0].Key, ".npack") {
		t.Errorf("conflicts %d, retired %v, %v", conflicts, retired, err)
	}
	cold := w.cold()
	for i := range svcs {
		if _, _, err := cold.Get(t.Context(), repo, gitpack.Hash(gitpack.Blob, noise(uint64(30+i), 64))); err != nil {
			t.Errorf("write %d: %v", i, err)
		}
	}
}
