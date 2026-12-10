package store_test

import (
	"bytes"
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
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
	var got []string
	err = errors.Join(err, rd.Copy(t.Context(), want, 0, nil, func(sha gitpack.SHA, raw *gitpack.Raw) error {
		switch {
		case raw == nil:
			got = append(got, "get")
		case raw.Whole != nil && gitpack.Hash(raw.Type, raw.Whole) == sha && raw.Size == int64(len(raw.Whole)):
			got = append(got, "whole")
		default:
			got = append(got, "wrong")
		}
		return nil
	}))
	if slices.Sort(got); err != nil || !slices.Equal(got, []string{"get", "whole", "whole", "whole"}) {
		t.Errorf("a copy of the native objects: %q, %v; want the chunked one read with Get and the others whole", got, err)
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
	a, b := svcs[0].NativeStats(), svcs[1].NativeStats()
	if a.Writes+b.Writes != 1 || a.Fallbacks[3]+b.Fallbacks[3] != 1 || store.NativeFallbackReasons[3] != "cap" {
		t.Errorf("native writes %d and cap fallbacks %d, want 1 and 1", a.Writes+b.Writes, a.Fallbacks[3]+b.Fallbacks[3])
	}
	var writes, caps int64
	for _, svc := range svcs {
		for _, r := range svc.NativeRepos() {
			if r.Repo != repo.String() {
				t.Errorf("native counters of %q, want %q", r.Repo, repo)
			}
			writes, caps = writes+r.Writes, caps+r.Fallbacks[3]
		}
	}
	if writes != 1 || caps != 1 {
		t.Errorf("native writes %d and cap fallbacks %d of the repository, want 1 and 1", writes, caps)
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

func TestNativeGraphsAnswerWalksAndADamagedOneHidesOnlyItself(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	svc := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	tree := []byte{}
	var tip gitpack.SHA
	var shas []gitpack.SHA
	for i := range 4 {
		c := fmt.Appendf(nil, "tree %s\nparent %s\nauthor a <a> 1 +0000\ncommitter a <a> %d +0000\n\nm\n", gitpack.Hash(gitpack.Tree, tree), tip, i)
		if _, err := svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Tree, Data: tree}, {Type: gitpack.Commit, Data: c}}); err != nil {
			t.Fatal(err)
		}
		tip = gitpack.Hash(gitpack.Commit, c)
		shas = append(shas, tip)
	}
	cold := w.cold()
	if _, _, err := cold.Get(t.Context(), repo, shas[1]); err != nil {
		t.Fatal(err)
	}
	rd, err := cold.Reader(t.Context(), repo)
	before := cold.CacheStats().IndexResident
	_, parents, _, ok, gerr := rd.GraphCommit(t.Context(), shas[1])
	if err := errors.Join(err, gerr); err != nil || !ok || len(parents) != 1 || parents[0] != shas[0] || cold.CacheStats().IndexResident-before < 100 {
		t.Fatalf("graph commit %v %v, charged %d, %v", ok, parents, cold.CacheStats().IndexResident-before, err)
	}
	for _, damage := range []func(){
		func() { w.flip(".npack", shas[3][:]) },
		func() {
			w.mem.mu.Lock()
			defer w.mem.mu.Unlock()
			for k, v := range w.mem.m {
				if strings.HasSuffix(k, ".npack") && bytes.Contains(v, shas[3][:]) {
					v[len(v)-1] ^= 0xff
				}
			}
		},
	} {
		damage()
		rd, err = w.cold().Reader(t.Context(), repo)
		for i, want := range []bool{true, true, true, false} {
			if _, _, _, ok, gerr := rd.GraphCommit(t.Context(), shas[i]); ok != want || gerr != nil || err != nil {
				t.Errorf("commit %d from the graph: %v, want %v (%v, %v)", i, ok, want, gerr, err)
			}
		}
	}
}
