package store_test

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/npack"
	"go.majorcontext.com/motte/internal/store"
)

func putNativeKey(t *testing.T, w *world, svc *store.Service, objs []gitpack.Object) string {
	t.Helper()
	before := map[string]bool{}
	w.mem.mu.Lock()
	for k := range w.mem.m {
		before[k] = true
	}
	w.mem.mu.Unlock()
	if _, err := svc.PutObjects(t.Context(), repo, objs); err != nil {
		t.Fatal(err)
	}
	w.mem.mu.Lock()
	defer w.mem.mu.Unlock()
	for k := range w.mem.m {
		if !before[k] && strings.HasSuffix(k, ".npack") {
			return k
		}
	}
	return ""
}

func editGraph(b []byte, edit func(region []byte)) {
	gOff, gEnd, _, _ := regions(b)
	edit(b[gOff:gEnd])
	sum := sha256.Sum256(b[gOff : gEnd-32])
	copy(b[gEnd-32:], sum[:])
}

func mayHold(t *testing.T, b []byte, names []gitpack.SHA) []gitpack.SHA {
	t.Helper()
	p, err := npack.Open(t.Context(), npack.Bytes(b), sha256.Sum256(b[len(b)-npack.TrailerSize:]), npack.Options{})
	if err != nil {
		t.Fatal(err)
	}
	var out []gitpack.SHA
	for _, s := range names {
		if ok, err := p.MayHold(t.Context(), s); ok && err == nil {
			out = append(out, s)
		}
	}
	return out
}

func TestAWalkSkipsANewerLayerWhoseGraphAccountsForItsCommits(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"listed", "unknown id", "damaged rows"} {
		listed := mode == "listed"
		w := newWorld(t)
		native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
		history, shas := commitObjects("f", 2400)
		putNativeKey(t, w, native, append(history[2100:], gitpack.Object{Type: gitpack.Tree}))
		newer := putNativeKey(t, w, native, history[:400])
		if len(mayHold(t, file(w, newer), shas[:300])) == 0 {
			t.Fatal("the filter of the newer file holds no older commit: the walk cannot meet a false positive")
		}
		w.mem.mu.Lock()
		editGraph(w.mem.m[newer], func(r []byte) {
			if mode == "unknown id" {
				le.PutUint32(r[len(r)-44:], 0xffff)
			} else if mode == "damaged rows" {
				le.PutUint64(r[len(r)-44-16*int(le.Uint32(r)):], 1<<40)
			}
		})
		w.mem.mu.Unlock()
		reads := &pageReads{Store: w.mem, w: w, only: map[string]bool{newer: true}}
		got, err := store.New(reads, w.meta).CommitWalk(t.Context(), repo, shas[299], 300, 64<<20, nil)
		if err != nil || len(got) != 300 || got[299].SHA != shas[0] || got[150].SHA != shas[149] {
			t.Fatalf("%s: %d commits, %v", mode, len(got), err)
		}
		if pages := reads.pages.Load(); (pages == 0) != listed {
			t.Errorf("%s: the walk read %d directory pages of the newer file: only a graph with a list and usable rows skips a false positive of its filter", mode, pages)
		}
	}
}

func TestTheReadAheadOfAWalkOverAGitBaseSkipsANativeTailThatAccountsForItsCommits(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	history, shas := commitObjects("b", 2400)
	importCommits(t, w, append(history[2100:], gitpack.Object{Type: gitpack.Tree}))
	newer := putNativeKey(t, w, native, history[:400])
	if len(mayHold(t, file(w, newer), shas[:300])) == 0 {
		t.Fatal("the filter of the native tail holds no base commit: the read ahead cannot meet a false positive")
	}
	reads := &pageReads{Store: w.mem, w: w, only: map[string]bool{newer: true}}
	got, err := store.New(reads, w.meta).CommitWalk(t.Context(), repo, shas[299], 300, 64<<20, nil)
	if err != nil || len(got) != 300 || got[299].SHA != shas[0] {
		t.Fatalf("walk: %d commits, %v", len(got), err)
	}
	if pages := reads.pages.Load(); pages != 0 {
		t.Errorf("the walk of 300 base commits read %d directory pages of the native tail, want 0: the read ahead must skip a layer whose graph proves that it lacks the commit, as the walk does", pages)
	}
}

func TestAWalkGetsANonCommitThatEveryLayerSkips(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	tree := gitpack.Object{Type: gitpack.Tree}
	blobs, _ := commitObjects("k", 1)
	blobs = append(blobs, tree)
	var names []gitpack.SHA
	for i := range 2000 {
		blobs = append(blobs, gitpack.Object{Type: gitpack.Blob, Data: fmt.Appendf(nil, "blob %d", i)})
		names = append(names, gitpack.Hash(gitpack.Blob, blobs[i+2].Data))
	}
	putNativeKey(t, w, native, blobs)
	history, _ := commitObjects("g", 1)
	if _, err := w.svc.PutObjects(t.Context(), repo, history); err != nil {
		t.Fatal(err)
	}
	onTree := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\nparent %s\n\nm\n", gitpack.Hash(tree.Type, nil), gitpack.Hash(tree.Type, nil))}
	newer := putNativeKey(t, w, native, []gitpack.Object{onTree})
	held := mayHold(t, file(w, newer), names)
	if len(held) == 0 {
		t.Fatal("the filter of the newer file holds no blob of the older file")
	}
	for _, start := range []gitpack.SHA{held[0], gitpack.Hash(onTree.Type, onTree.Data)} {
		_, err := store.New(w.mem, w.meta).CommitWalk(t.Context(), repo, start, 2, 1<<20, nil)
		if err == nil || errors.Is(err, store.ErrNotFound) {
			t.Errorf("a walk from %s that meets a non-commit: %v, want the error of its kind", start, err)
		}
	}
}

func TestAWriteWhoseGraphMissesACommitGoesToGit(t *testing.T) {
	t.Parallel()
	big := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\n\n%s", gitpack.Hash(gitpack.Tree, nil), strings.Repeat("y", 1200<<10))}
	small := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\n\ns", gitpack.Hash(gitpack.Tree, nil))}
	for _, listed := range []gitpack.SHA{{0xff}, gitpack.Hash(small.Type, small.Data)} {
		w := newWorld(t)
		edit := store.WithNativeEdit(func(b []byte) { editGraph(b, func(r []byte) { copy(r[len(r)-52:len(r)-32], listed[:]) }) })
		native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }), edit)
		if key := putNativeKey(t, w, native, []gitpack.Object{big, small, {Type: gitpack.Tree}}); key != "" {
			t.Errorf("list %s: the put uploaded %s, want no native file", listed, key)
		}
		if st := native.NativeStats(); st.Writes != 0 || st.Fallbacks[4] != 1 || store.NativeFallbackReasons[4] != "coverage" {
			t.Errorf("list %s: stats %+v, want one coverage fallback", listed, st)
		}
		sha := gitpack.Hash(big.Type, big.Data)
		if got, err := store.New(w.mem, w.meta).CommitWalk(t.Context(), repo, sha, 1, 4<<20, nil); err != nil || len(got) != 1 {
			t.Errorf("list %s: a walk of the commit of the git pack: %d, %v", listed, len(got), err)
		}
	}
}

func TestACommitThatTheGraphDoesNotAccountForCountsAsCorruption(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	big := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\n\n%s", gitpack.Hash(gitpack.Tree, nil), strings.Repeat("y", 1200<<10))}
	small := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\n\ns", gitpack.Hash(gitpack.Tree, nil))}
	key := putNativeKey(t, w, native, []gitpack.Object{big, small, {Type: gitpack.Tree}})
	w.mem.mu.Lock()
	editGraph(w.mem.m[key], func(r []byte) { copy(r[len(r)-52:len(r)-32], slices.Repeat([]byte{0xff}, 20)) })
	w.mem.mu.Unlock()
	svc := store.New(w.mem, w.meta)
	sha := gitpack.Hash(big.Type, big.Data)
	if got, err := svc.CommitWalk(t.Context(), repo, sha, 1, 4<<20, nil); err != nil || len(got) != 1 || svc.NativeStats().Corruptions != 1 {
		t.Errorf("a walk of a commit that the list misses: %d commits, %v, %d corruptions; want it served and counted once", len(got), err, svc.NativeStats().Corruptions)
	}
}
