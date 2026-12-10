package store_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

// flatChain stores a chain of commits, each with a flat tree of the blobs that files gives for it, and returns its tip.
func flatChain(t *testing.T, w *world, files func(i int) [][]byte, commits int) gitpack.SHA {
	t.Helper()
	var tip gitpack.SHA
	for i := range commits {
		var tree []byte
		var objs []gitpack.Object
		for j, data := range files(i) {
			b := blob(data)
			sha := gitpack.Hash(gitpack.Blob, data)
			tree = append(append(tree, fmt.Sprintf("100644 f%05d\x00", j)...), sha[:]...)
			objs = append(objs, b)
		}
		text := fmt.Sprintf("tree %s\n", gitpack.Hash(gitpack.Tree, tree))
		if i > 0 {
			text += fmt.Sprintf("parent %s\n", tip)
		}
		text += fmt.Sprintf("author a <a@b> %d +0000\ncommitter a <a@b> %d +0000\n\nc%d\n", i, i, i)
		c := gitpack.Object{Type: gitpack.Commit, Data: []byte(text)}
		if _, err := w.svc.PutObjects(t.Context(), repo, append(objs, gitpack.Object{Type: gitpack.Tree, Data: tree}, c)); err != nil {
			t.Fatal(err)
		}
		tip = gitpack.Hash(gitpack.Commit, c.Data)
	}
	w.svc.WaitKept()
	return tip
}

func historyOf(t *testing.T, w *world, l store.HistoryLimits, tip gitpack.SHA, n int, opts ...store.Option) (store.History, [][]byte, error) {
	t.Helper()
	svc := store.New(w.mem, w.meta, append([]store.Option{store.WithHistoryLimits(l)}, opts...)...)
	a, err := svc.HistoryPack(t.Context(), repo, tip, n, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	h, err := a.Window(t.Context())
	if err != nil {
		return h, nil, err
	}
	var packs [][]byte
	for i := 0; ; i++ {
		p, ok, err := a.Pack(t.Context(), i)
		if err != nil {
			return h, packs, err
		}
		if !ok {
			return h, packs, nil
		}
		packs = append(packs, p)
	}
}

func distinct(seed, count, size int) [][]byte {
	out := make([][]byte, count)
	for j := range out {
		out[j] = noise(uint64(seed*count+j), size)
		out[j][0], out[j][1] = byte(seed), byte(j)
	}
	return out
}

func TestTheAnswerOfAHistoryBuildStaysInItsBoundsWhenItsNewestCommitDoesNot(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tip := flatChain(t, w, func(i int) [][]byte { return distinct(i, 4, 3000) }, 1)
	l := store.DefaultHistoryLimits
	l.AnswerBytes = 7000
	h, _, err := historyOf(t, w, l, tip, 1)
	if err != nil || len(h.Commits) != 1 || h.Bytes > l.AnswerBytes || len(h.Large) < 2 {
		t.Errorf("a commit of 12000 blob bytes over an answer cap of 7000: %d commits, %d bytes, %d named large, %v; want the commit, at most 7000 bytes, and the rest named", len(h.Commits), h.Bytes, len(h.Large), err)
	}
	l = store.DefaultHistoryLimits
	l.Budget, l.ReadBytes, l.PlanBytes = 32<<20, 16<<20, 8<<20
	if _, _, err := historyOf(t, w, l, tip, 1); !errors.Is(err, store.ErrBusy) {
		t.Errorf("an answer whose write needs more than the budget of builds got %v, want busy", err)
	}
}

func TestAHistoryPlanChargesTheObjectsThatItTracks(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tip := flatChain(t, w, func(i int) [][]byte {
		if i == 0 {
			return nil
		}
		out := make([][]byte, 3000)
		for j := range out {
			out[j] = fmt.Appendf(nil, "%d", j)
		}
		return out
	}, 2)
	l := store.DefaultHistoryLimits
	l.PlanBytes = 600 << 10
	if h, _, err := historyOf(t, w, l, tip, 2); !errors.Is(err, store.ErrBusy) {
		t.Errorf("a plan of 3000 objects under a cap of 600 KiB got %d commits and %v, want busy", len(h.Commits), err)
	}
}

func TestAHistoryWindowWhoseFirstBatchPassesThePlanCapIsCutAtItsOldestEnd(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tip := flatChain(t, w, func(i int) [][]byte {
		out := distinct(0, 200, 8)
		out[i] = fmt.Appendf(nil, "changed %d", i)
		return out
	}, 6)
	l := store.DefaultHistoryLimits
	l.PlanBytes = 120 << 10
	h, _, err := historyOf(t, w, l, tip, 6)
	if err != nil || len(h.Commits) == 0 || len(h.Commits) >= 6 || h.Complete {
		t.Errorf("a window of 6 commits over its plan cap: %d commits, complete %v, %v; want a cut window", len(h.Commits), h.Complete, err)
	}
}

// bigChain imports a chain of commits, each with an empty tree and a message of size bytes, one pack each.
func bigChain(t *testing.T, w *world, commits, size int) gitpack.SHA {
	t.Helper()
	tree := gitpack.Object{Type: gitpack.Tree}
	var tip gitpack.SHA
	for i := range commits {
		text := fmt.Sprintf("tree %s\n", gitpack.Hash(tree.Type, tree.Data))
		if i > 0 {
			text += fmt.Sprintf("parent %s\n", tip)
		}
		text += fmt.Sprintf("author a <a@b> %d +0000\ncommitter a <a@b> %d +0000\n\n", i, i)
		c := gitpack.Object{Type: gitpack.Commit, Data: append([]byte(text), bytes.Repeat([]byte("x"), size)...)}
		pack, idx, _ := gitpack.Build([]gitpack.Object{tree, c})
		if err := w.svc.ImportPack(t.Context(), repo, fmt.Sprintf("%x", sha256.Sum256(pack)), idx, pack); err != nil {
			t.Fatal(err)
		}
		tip = gitpack.Hash(c.Type, c.Data)
	}
	w.svc.WaitKept()
	return tip
}

func TestTheAnswerOfAHistoryBuildCountsTheRealBytesOfCommitsFromACommitGraph(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tip := bigChain(t, w, 2, 2<<20)
	l := store.DefaultHistoryLimits
	l.AnswerBytes = 3 << 20
	h, packs, err := historyOf(t, w, l, tip, 2)
	if err != nil {
		t.Fatal(err)
	}
	var real int64
	for _, p := range packs {
		objs, err := gitpack.Unpack(t.Context(), p, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range objs {
			real += int64(len(o.Data))
		}
	}
	if real > l.AnswerBytes || real != h.Bytes {
		t.Errorf("two commits of 2 MiB under an answer cap of 3 MiB: %d commits, %d bytes in the packs, %d counted", len(h.Commits), real, h.Bytes)
	}
}

func TestAHistoryPlanWhoseCommitWalkPassesItsCapReadsTheCommitsOneAtATime(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tip := bigChain(t, w, 3, 400<<10)
	l := store.DefaultHistoryLimits
	l.PlanBytes = 2 << 20
	h, _, err := historyOf(t, w, l, tip, 3)
	if err != nil || len(h.Commits) == 0 {
		t.Errorf("a window of 3 commits of 400 KiB whose walk passes a plan cap of 2 MiB: %d commits, %v; want the commits that fit", len(h.Commits), err)
	}
}

func TestTheLargeFrameOfAHistoryAnswerStaysInItsBound(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tip := flatChain(t, w, func(i int) [][]byte { return distinct(i, 40, 100) }, 1)
	l := store.DefaultHistoryLimits
	l.AnswerBytes = 1600
	if h, _, err := historyOf(t, w, l, tip, 1, store.WithHistoryLargeBytes(1000)); !errors.Is(err, store.ErrBusy) {
		t.Errorf("a newest commit that names %d blobs over a large frame bound of 1000 bytes got %v, want busy", len(h.Large), err)
	}
}
