package store_test

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/store"
)

func commitChain(t *testing.T, w *world, n int, pad int) []gitpack.SHA {
	t.Helper()
	tree := gitpack.Hash(gitpack.Tree, nil)
	objs := []gitpack.Object{{Type: gitpack.Tree}}
	var shas []gitpack.SHA
	for i := range n {
		body := fmt.Sprintf("tree %s\n", tree)
		if i > 0 {
			body += fmt.Sprintf("parent %s\n", shas[i-1])
		}
		body += fmt.Sprintf("author a <a@x> %d +0000\ncommitter a <a@x> %d +0000\n\nc%d %s\n", 1700000000+i, 1700000000+i, i, strings.Repeat("x", pad))
		o := gitpack.Object{Type: gitpack.Commit, Data: []byte(body)}
		objs = append(objs, o)
		shas = append(shas, gitpack.Hash(o.Type, o.Data))
	}
	if _, err := w.svc.PutObjects(t.Context(), repo, objs); err != nil {
		t.Fatal(err)
	}
	return shas
}

func TestCommitWalkVisitsTheAncestorsBreadthFirstAndStopsAtItsBounds(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	shas := commitChain(t, w, 10, 0)
	tip := shas[9]
	names := func(rc []store.RawCommit) []gitpack.SHA {
		var out []gitpack.SHA
		for _, c := range rc {
			out = append(out, c.SHA)
		}
		return out
	}
	got, err := w.svc.CommitWalk(t.Context(), repo, tip, 4, 1<<20, nil)
	if err != nil || len(got) != 4 || names(got)[0] != tip || names(got)[3] != shas[6] {
		t.Fatalf("limit 4: %v, %v", names(got), err)
	}
	if got, err = w.svc.CommitWalk(t.Context(), repo, tip, 100, 1<<20, nil); err != nil || len(got) != 10 {
		t.Fatalf("a chain of 10 under limit 100: %d commits, %v", len(got), err)
	}
	if got, err = w.svc.CommitWalk(t.Context(), repo, tip, 100, 1, nil); err != nil || len(got) != 1 {
		t.Fatalf("a byte bound of 1: %d commits, %v, want the first commit alone", len(got), err)
	}
	one, err := w.svc.CommitWalk(t.Context(), repo, tip, 100, 1<<20, nil)
	if err != nil || len(one) < 3 {
		t.Fatalf("walk: %d commits, %v", len(one), err)
	}
	size := int64(len(one[0].Data) + len(one[1].Data))
	if got, err = w.svc.CommitWalk(t.Context(), repo, tip, 100, size, nil); err != nil || len(got) != 2 {
		t.Fatalf("a byte bound that holds two commits: %d commits, %v, want 2", len(got), err)
	}
	if got, err = w.svc.CommitWalk(t.Context(), repo, tip, 100, size-1, nil); err != nil || len(got) != 1 {
		t.Fatalf("a byte bound one under two commits: %d commits, %v, want 1: the walk must stop before the commit that passes the bound", len(got), err)
	}
	if _, err = w.svc.CommitWalk(t.Context(), repo, gitpack.Hash(gitpack.Commit, []byte("absent")), 5, 1<<20, nil); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("a missing start commit answered %v, want ErrNotFound", err)
	}
	grown := 0
	if _, err = w.svc.CommitWalk(t.Context(), repo, tip, 3, 1<<20, func(int64, int64) error { grown++; return nil }); err != nil || grown != 3 {
		t.Fatalf("grow was called %d times, %v, want once for each commit read", grown, err)
	}
}

func TestCommitWalkEndsABranchAtAParentTheRepositoryLacks(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tree := gitpack.Hash(gitpack.Tree, nil)
	missing := gitpack.Hash(gitpack.Commit, []byte("not stored"))
	body := fmt.Sprintf("tree %s\nparent %s\nauthor a <a@x> 1 +0000\ncommitter a <a@x> 1 +0000\n\nroot\n", tree, missing)
	o := gitpack.Object{Type: gitpack.Commit, Data: []byte(body)}
	if _, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Tree}, o}); err != nil {
		t.Fatal(err)
	}
	got, err := w.svc.CommitWalk(t.Context(), repo, gitpack.Hash(o.Type, o.Data), 10, 1<<20, nil)
	if err != nil || len(got) != 1 {
		t.Fatalf("a commit with a missing parent: %d commits, %v, want it alone", len(got), err)
	}
}

func TestCommitWalkIsNotCutByTheFootprintOfAParentThatThePackStoresAsADelta(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tree := gitpack.Hash(gitpack.Tree, nil)
	commit := func(n int, parent *gitpack.SHA) []byte {
		p := ""
		if parent != nil {
			p = "parent " + parent.String() + "\n"
		}
		return fmt.Appendf(nil, "tree %s\n%sauthor a <a> %d +0000\ncommitter a <a> %d +0000\n\nc%d %s\n", tree, p, n, n, n, strings.Repeat("x", 200))
	}
	c0 := commit(0, nil)
	s0 := gitpack.Hash(gitpack.Commit, c0)
	c1 := commit(1, &s0)
	s1 := gitpack.Hash(gitpack.Commit, c1)
	c2 := commit(2, &s1)
	s2 := gitpack.Hash(gitpack.Commit, c2)
	body := []byte("PACK\x00\x00\x00\x02\x00\x00\x00\x04")
	at := map[string]int{}
	add := func(name string, e []byte) {
		at[name] = len(body)
		body = append(body, e...)
	}
	add("tree", entryBytes(2, nil, nil))
	add("c0", entryBytes(1, nil, c0))
	add("c1", entryBytes(6, gitpack.EncodeOfs(int64(len(body)-at["c0"])), insertDelta(len(c0), c1)))
	add("c2", entryBytes(1, nil, c2))
	sum := sha1.Sum(body)
	pack := append(body, sum[:]...)
	es := []gitpack.IdxEntry{{Name: tree, Off: uint32(at["tree"])}, {Name: s0, Off: uint32(at["c0"])}, {Name: s1, Off: uint32(at["c1"])}, {Name: s2, Off: uint32(at["c2"])}}
	slices.SortFunc(es, func(a, b gitpack.IdxEntry) int { return bytes.Compare(a.Name[:], b.Name[:]) })
	id := sha256.Sum256(pack)
	if err := w.svc.ImportPack(t.Context(), repo, hex.EncodeToString(id[:]), gitpack.BuildIdx(es, sum), pack); err != nil {
		t.Fatal(err)
	}
	var footprints []int64
	got, err := w.cold().CommitWalk(t.Context(), repo, s2, 10, 4<<20, func(_, footprint int64) error { footprints = append(footprints, footprint); return nil })
	if err != nil || len(got) != 3 {
		t.Fatalf("a cold walk over a pack with a delta parent returned %d commits, %v, want 3: the footprint of reading a delta is not commit data (footprints %v)", len(got), err, footprints)
	}
	if !slices.Contains(footprints, int64(gitpack.MaxObjectBytes)) {
		t.Errorf("the walk saw footprints %v, none of them the footprint of a delta: the test no longer reads a delta", footprints)
	}
}

func TestCommitWalkReadsNoParentAfterAFirstCommitThatPassesTheByteBound(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tree := gitpack.Hash(gitpack.Tree, nil)
	parent := fmt.Appendf(nil, "tree %s\nauthor a <a> 1 +0000\ncommitter a <a> 1 +0000\n\nparent\n", tree)
	parentSHA := gitpack.Hash(gitpack.Commit, parent)
	big := fmt.Appendf(nil, "tree %s\nparent %s\nauthor a <a> 2 +0000\ncommitter a <a> 2 +0000\n\n%s\n", tree, parentSHA, strings.Repeat("x", 3<<20))
	bigSHA := gitpack.Hash(gitpack.Commit, big)
	if _, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Tree}, {Type: gitpack.Commit, Data: parent}, {Type: gitpack.Commit, Data: big}}); err != nil {
		t.Fatal(err)
	}
	reads := 0
	got, err := w.svc.CommitWalk(t.Context(), repo, bigSHA, 10, 1<<20, func(_, _ int64) error { reads++; return nil })
	if err != nil || len(got) != 1 || reads != 1 {
		t.Fatalf("%d commits after %d reads, %v, want the first commit alone after one read: no read once the data passes the bound", len(got), reads, err)
	}
}

func TestCommitWalkReadsAHistoryInFewBucketReads(t *testing.T) {
	t.Parallel()
	for _, newestFirst := range []bool{true, false} {
		w := newWorld(t)
		tree := gitpack.Hash(gitpack.Tree, nil)
		objs := []gitpack.Object{{Type: gitpack.Tree}}
		var shas []gitpack.SHA
		for i := range 1000 {
			body := fmt.Sprintf("tree %s\n", tree)
			if i > 0 {
				body += fmt.Sprintf("parent %s\n", shas[i-1])
			}
			body += fmt.Sprintf("author a <a@x> %d +0000\ncommitter a <a@x> %d +0000\n\nc%d %s\n", 1700000000+i, 1700000000+i, i, strings.Repeat("x", 400))
			o := gitpack.Object{Type: gitpack.Commit, Data: []byte(body)}
			objs = append(objs, o)
			shas = append(shas, gitpack.Hash(o.Type, o.Data))
		}
		if newestFirst {
			slices.Reverse(objs)
		}
		pack, idx, _ := gitpack.Build(objs)
		sum := sha256.Sum256(pack)
		if err := w.svc.ImportPack(t.Context(), repo, hex.EncodeToString(sum[:]), idx, pack); err != nil {
			t.Fatal(err)
		}
		svc := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
		before := w.spy.reads.Load()
		got, err := svc.CommitWalk(t.Context(), repo, shas[999], 1000, 4<<20, nil)
		if err != nil || len(got) != 1000 {
			t.Fatalf("walk: %d commits, %v", len(got), err)
		}
		if reads := w.spy.reads.Load() - before; reads > 6 {
			t.Fatalf("newest first %v: a walk of 1000 commits made %d bucket reads, want a few: each read is a store round trip", newestFirst, reads)
		}
	}
}

func importCommits(t *testing.T, w *world, objs []gitpack.Object) {
	t.Helper()
	pack, idx, _ := gitpack.Build(objs)
	sum := sha256.Sum256(pack)
	if err := w.svc.ImportPack(t.Context(), repo, hex.EncodeToString(sum[:]), idx, pack); err != nil {
		t.Fatal(err)
	}
}

func commitObjects(prefix string, n int) ([]gitpack.Object, []gitpack.SHA) {
	tree := gitpack.Hash(gitpack.Tree, nil)
	objs := make([]gitpack.Object, 0, n)
	var shas []gitpack.SHA
	for i := range n {
		body := fmt.Sprintf("tree %s\n", tree)
		if i > 0 {
			body += fmt.Sprintf("parent %s\n", shas[i-1])
		}
		body += fmt.Sprintf("author a <a@x> %d +0000\ncommitter a <a@x> %d +0000\n\n%s%d %s\n", 1700000000+i, 1700000000+i, prefix, i, strings.Repeat("x", 300))
		o := gitpack.Object{Type: gitpack.Commit, Data: []byte(body)}
		objs = append(objs, o)
		shas = append(shas, gitpack.Hash(o.Type, o.Data))
	}
	slices.Reverse(objs)
	return objs, shas
}

func TestCommitWalkOverAMergedLayerReadsItsRecordsInFewBucketReads(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	history, shas := commitObjects("h", 1000)
	other, _ := commitObjects("o", 9000)
	importCommits(t, w, append(history, gitpack.Object{Type: gitpack.Tree}))
	importCommits(t, w, other)
	for range 3 {
		if err := w.svc.Maintain(t.Context(), repo); err != nil {
			t.Fatal(err)
		}
	}
	svc := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	before := w.spy.reads.Load()
	got, err := svc.CommitWalk(t.Context(), repo, shas[999], 1000, 4<<20, nil)
	if err != nil || len(got) != 1000 {
		t.Fatalf("walk: %d commits, %v", len(got), err)
	}
	if reads := w.spy.reads.Load() - before; reads > 8 {
		t.Fatalf("a walk of 1,000 commits over a merged layer of 10,000 made %d bucket reads (layers %q), want a few: the records of the layer must be read whole, not a block of 7 KiB at a time", reads, w.classes())
	}
}

type gaugeBucket struct {
	bucket.Store
	cur, most atomic.Int64
}

func (g *gaugeBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.HasSuffix(key, ".pack") || n < 16<<10 {
		return g.Store.GetRange(ctx, key, off, n)
	}
	now := g.cur.Add(n)
	for {
		m := g.most.Load()
		if now <= m || g.most.CompareAndSwap(m, now) {
			break
		}
	}
	for range 200 {
		runtime.Gosched()
	}
	defer g.cur.Add(-n)
	return g.Store.GetRange(ctx, key, off, n)
}

func TestWarmReadsOfALayerStayInsideTheReadBudget(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	history, shas := commitObjects("h", 1000)
	other, _ := commitObjects("o", 3000)
	importCommits(t, w, append(history, gitpack.Object{Type: gitpack.Tree}))
	importCommits(t, w, other)
	for range 3 {
		if err := w.svc.Maintain(t.Context(), repo); err != nil {
			t.Fatal(err)
		}
	}
	const chunkBlocks = 4
	chunk := int64(chunkBlocks * 256 * 28)
	g := &gaugeBucket{Store: w.spy}
	svc := store.New(g, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithWarmChunkBlocks(chunkBlocks), store.WithRawReadBudget(3*chunk+chunk/2))
	got, err := svc.CommitWalk(t.Context(), repo, shas[999], 1000, 4<<20, nil)
	if err != nil || len(got) != 1000 {
		t.Fatalf("walk: %d commits, %v", len(got), err)
	}
	if most := g.most.Load(); most > chunk {
		t.Fatalf("%d bytes of the record region were in flight at once, want at most one read of %d: each read holds 3 times its length of a budget that admits one", most, chunk)
	}
}
