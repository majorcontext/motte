package store_test

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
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
		for i := range 500 {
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
		got, err := svc.CommitWalk(t.Context(), repo, shas[499], 500, 4<<20, nil)
		if err != nil || len(got) != 500 {
			t.Fatalf("walk: %d commits, %v", len(got), err)
		}
		if reads := w.spy.reads.Load() - before; reads > 6 {
			t.Fatalf("newest first %v: a walk of 500 commits made %d bucket reads, want a few: each read is a store round trip", newestFirst, reads)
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

func TestALayerLoadThatStartsAfterAnotherEndedReadsNothing(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	if _, err := native.PutObjects(t.Context(), repo, []gitpack.Object{blob([]byte("native"))}); err != nil {
		t.Fatal(err)
	}
	svc := w.cold()
	join := func() (loads, read int64) {
		ctx, st := store.WithStats(t.Context())
		if err := store.JoinLoadForTest(ctx, svc, repo); err != nil {
			t.Fatal(err)
		}
		return st.HandleLoads.Load(), st.HandleBytes.Load()
	}
	if loads, read := join(); loads != 1 || read == 0 {
		t.Errorf("the first load counted %d loads of %d bytes, want 1 that reads the bucket", loads, read)
	}
	if loads, _ := join(); loads != 0 || svc.CacheStats().HandleLoads != 1 {
		t.Errorf("a caller that missed the caches before the load ended counted %d loads, %d in all, want 0 and 1", loads, svc.CacheStats().HandleLoads)
	}
	store.DropLayers(svc)
	if loads, read := join(); loads != 1 || read != 0 {
		t.Errorf("a load from the range cache counted %d loads of %d bytes, want 1 of 0", loads, read)
	}
}

func TestCommitWalksOverAMergedLayer(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	history, shas := commitObjects("h", 1000)
	other, _ := commitObjects("o", 1000)
	importCommits(t, w, append(history, gitpack.Object{Type: gitpack.Tree}))
	importCommits(t, w, other)
	for range 3 {
		if err := w.svc.Maintain(t.Context(), repo); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("a walk reads the records of the layer in few bucket reads", func(t *testing.T) {
		reads := &spy{Store: w.mem}
		svc := store.New(reads, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
		got, err := svc.CommitWalk(t.Context(), repo, shas[999], 400, 4<<20, nil)
		if err != nil || len(got) != 400 {
			t.Fatalf("walk: %d commits, %v", len(got), err)
		}
		if n := reads.reads.Load(); n > 8 {
			t.Fatalf("a walk of 400 commits over a merged layer of 2,000 made %d bucket reads (layers %q), want a few: the records of the layer must be read whole, not a block of 7 KiB at a time", n, w.classes())
		}
	})
	t.Run("warm reads of the layer stay inside the read budget", func(t *testing.T) {
		const chunkBlocks = 4
		chunk := int64(chunkBlocks * 256 * 28)
		g := &gaugeBucket{Store: w.mem}
		svc := store.New(g, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithWarmChunkBlocks(chunkBlocks), store.WithRawReadBudget(3*chunk+chunk/2))
		got, err := svc.CommitWalk(t.Context(), repo, shas[999], 1000, 4<<20, nil)
		if err != nil || len(got) != 1000 {
			t.Fatalf("walk: %d commits, %v", len(got), err)
		}
		if most := g.most.Load(); most > chunk || most == 0 {
			t.Fatalf("%d bytes of the record region were in flight at once, want at most one read of %d: each read holds 3 times its length of a budget that admits one", most, chunk)
		}
	})
	t.Run("a walk reads a layer above the warm bound in spans", func(t *testing.T) {
		reads := &markedReads{Store: w.mem, reads: map[string][2]int{}}
		svc := store.New(reads, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithWarmLayerBytes(1), store.WithWarmSpanBlocks(4))
		got, err := svc.CommitWalk(t.Context(), repo, shas[998], 999, 4<<20, nil)
		if err != nil || len(got) != 999 {
			t.Fatalf("walk: %d commits, %v", len(got), err)
		}
		if n := reads.reads[".midx"][0]; n == 0 || n > 3 {
			t.Fatalf("a walk of 999 commits made %d reads of the records of a merged layer of 8 blocks, want 1 to 3: a layer above the warm bound must be read in spans of 4 blocks, not a block for each miss", n)
		}
	})
	t.Run("a warm lookup of names in a layer below the warm bound reads the layer whole", func(t *testing.T) {
		reads := &markedReads{Store: w.mem, reads: map[string][2]int{}}
		svc := store.New(reads, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithWarmChunkBlocks(64), store.WithRunGapBlocks(0))
		if n, err := store.PlaceWarmForTest(t.Context(), svc, repo, []gitpack.SHA{shas[0], shas[300], shas[600], shas[900]}); err != nil || n != 4 {
			t.Fatalf("placed %d of 4 names: %v", n, err)
		}
		if n := reads.reads[".midx"][0]; n != 2 {
			t.Fatalf("a warm lookup of 4 names made %d reads of a merged layer of 8 blocks, want 2 (its head and its records): a batch must read a layer below the warm bound whole, as a single lookup does", n)
		}
	})
}

type gaugeBucket struct {
	bucket.Store
	cur, most atomic.Int64
}

func (g *gaugeBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.HasSuffix(key, ".pack") || strings.Contains(key, "/walks/") || n < 16<<10 {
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

func walkNames(t *testing.T, w *world) []string {
	t.Helper()
	names, err := w.mem.List(t.Context(), "repos/native/", "", 1000)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, n := range names {
		if strings.Contains(n, "/walks/") {
			out = append(out, n)
		}
	}
	return out
}

func TestACompleteWalkIsKeptAndAnotherServiceReadsItInOneObject(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	shas := commitChain(t, w, 50, 100)
	first := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	want, err := first.CommitWalk(t.Context(), repo, shas[49], 1000, 4<<20, nil)
	if err != nil || len(want) != 50 {
		t.Fatalf("first walk: %d commits, %v", len(want), err)
	}
	store.WaitForKeptWalks(first)
	if got := walkNames(t, w); len(got) != 1 {
		t.Fatalf("kept walks %v, want one", got)
	}
	second := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	before := w.spy.reads.Load()
	got, err := second.CommitWalk(t.Context(), repo, shas[49], 1000, 4<<20, nil)
	if err != nil || len(got) != 50 {
		t.Fatalf("second walk: %d commits, %v", len(got), err)
	}
	for i := range got {
		if got[i].SHA != want[i].SHA || !bytes.Equal(got[i].Data, want[i].Data) {
			t.Fatalf("commit %d differs from the first walk", i)
		}
	}
	if reads := w.spy.reads.Load() - before; reads != 1 {
		t.Fatalf("a kept walk cost %d bucket reads, want 1", reads)
	}
	if other, err := second.CommitWalk(t.Context(), repo, shas[49], 20, 4<<20, nil); err != nil || len(other) != 20 {
		t.Fatalf("another limit: %d commits, %v: the key must hold the inputs", len(other), err)
	}
}

func TestAKeptWalkThatFailsItsCheckIsDroppedAndTheWalkIsRedone(t *testing.T) {
	t.Parallel()
	for name, damage := range map[string]func([]byte) []byte{
		"garbage":        func([]byte) []byte { return []byte("MWK2garbage") },
		"truncated":      func(b []byte) []byte { return b[:len(b)-7] },
		"wrong reason":   func(b []byte) []byte { b[20] = 1; return b },
		"changed commit": func(b []byte) []byte { b[len(b)-3] ^= 1; return b },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			w := newWorld(t)
			shas := commitChain(t, w, 20, 100)
			first := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
			want, err := first.CommitWalk(t.Context(), repo, shas[19], 1000, 4<<20, nil)
			if err != nil {
				t.Fatal(err)
			}
			store.WaitForKeptWalks(first)
			names := walkNames(t, w)
			if len(names) != 1 {
				t.Fatalf("kept walks %v", names)
			}
			b, err := w.mem.Get(t.Context(), names[0])
			if err != nil {
				t.Fatal(err)
			}
			ver, err := w.mem.Version(t.Context(), names[0])
			if err != nil {
				t.Fatal(err)
			}
			if err := w.mem.Delete(t.Context(), names[0], ver); err != nil {
				t.Fatal(err)
			}
			if _, err := w.mem.Create(t.Context(), names[0], damage(slices.Clone(b))); err != nil {
				t.Fatal(err)
			}
			second := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
			got, err := second.CommitWalk(t.Context(), repo, shas[19], 1000, 4<<20, nil)
			if err != nil || len(got) != len(want) {
				t.Fatalf("walk over a damaged kept walk: %d commits, %v", len(got), err)
			}
			for i := range got {
				if got[i].SHA != want[i].SHA {
					t.Fatalf("commit %d: %s, want %s", i, got[i].SHA, want[i].SHA)
				}
			}
			store.WaitForKeptWalks(second)
			if again := walkNames(t, w); len(again) != 1 {
				t.Fatalf("kept walks %v after the redo, want the damaged one replaced by one good one", again)
			}
		})
	}
}

func TestAKeptWalkThatStoppedAtTheByteBoundIsKeptAndRead(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	shas := commitChain(t, w, 40, 100)
	first := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	want, err := first.CommitWalk(t.Context(), repo, shas[39], 1000, 3000, nil)
	if err != nil || len(want) == 0 || len(want) >= 40 {
		t.Fatalf("bounded walk: %d commits, %v", len(want), err)
	}
	store.WaitForKeptWalks(first)
	second := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	before := w.spy.reads.Load()
	got, err := second.CommitWalk(t.Context(), repo, shas[39], 1000, 3000, nil)
	if err != nil || len(got) != len(want) {
		t.Fatalf("second bounded walk: %d commits, %v, want %d", len(got), err, len(want))
	}
	if reads := w.spy.reads.Load() - before; reads != 1 {
		t.Fatalf("a kept bounded walk cost %d bucket reads, want 1", reads)
	}
}

func TestAKeptWalkThatForgesItsByteBoundIsDropped(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	shas := commitChain(t, w, 40, 100)
	first := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	want, err := first.CommitWalk(t.Context(), repo, shas[39], 1000, 3000, nil)
	if err != nil || len(want) >= 40 {
		t.Fatalf("bounded walk: %d commits, %v", len(want), err)
	}
	store.WaitForKeptWalks(first)
	names := walkNames(t, w)
	b, err := w.mem.Get(t.Context(), names[0])
	if err != nil {
		t.Fatal(err)
	}
	ver, err := w.mem.Version(t.Context(), names[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := w.mem.Delete(t.Context(), names[0], ver); err != nil {
		t.Fatal(err)
	}
	b[len(b)-1] ^= 1
	b[22] ^= 1
	if _, err := w.mem.Create(t.Context(), names[0], b); err != nil {
		t.Fatal(err)
	}
	second := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	got, err := second.CommitWalk(t.Context(), repo, shas[39], 1000, 3000, nil)
	if err != nil || len(got) != len(want) {
		t.Fatalf("walk over a forged kept walk: %d commits, %v, want %d", len(got), err, len(want))
	}
}

func TestAWalkThatMeetsAMissingParentIsNotKept(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tree := gitpack.Hash(gitpack.Tree, nil)
	missing := gitpack.Hash(gitpack.Commit, []byte("not stored"))
	o := gitpack.Object{Type: gitpack.Commit, Data: fmt.Appendf(nil, "tree %s\nparent %s\nauthor a <a@x> 1 +0000\ncommitter a <a@x> 1 +0000\n\nroot\n", tree, missing)}
	if _, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Tree}, o}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.svc.CommitWalk(t.Context(), repo, gitpack.Hash(o.Type, o.Data), 10, 4<<20, nil); err != nil {
		t.Fatal(err)
	}
	store.WaitForKeptWalks(w.svc)
	if got := walkNames(t, w); len(got) != 0 {
		t.Fatalf("a walk that stopped at a parent that the store lacks was kept: %v: the parent may arrive later", got)
	}
}

func TestMaintenanceDeletesOldAndSurplusKeptWalks(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	commitChain(t, w, 3, 10)
	prefix := "repos/native/" + base64.RawURLEncoding.EncodeToString([]byte(repo.Path)) + "/walks/"
	now := w.clock.Now()
	add := func(i int, at time.Time) string {
		n := fmt.Sprintf("%s%040x.1000.4194304", prefix, i)
		b := binary.BigEndian.AppendUint64([]byte("MWK2"), uint64(at.UnixNano()))
		b = binary.BigEndian.AppendUint64(b, 21)
		if _, err := w.mem.Create(t.Context(), n, append(b, 0)); err != nil {
			t.Fatal(err)
		}
		return n
	}
	old := add(0, now.Add(-8*24*time.Hour))
	var fresh []string
	for i := 1; i <= 35; i++ {
		fresh = append(fresh, add(i, now.Add(-time.Duration(40-i)*time.Minute)))
	}
	if err := w.svc.Maintain(t.Context(), repo); err != nil {
		t.Fatal(err)
	}
	left := walkNames(t, w)
	if len(left) != 32 {
		t.Fatalf("%d kept walks left, want the 32 newest", len(left))
	}
	if slices.Contains(left, old) || slices.Contains(left, fresh[0]) || !slices.Contains(left, fresh[34]) {
		t.Fatalf("kept walks %v: the old one and the oldest surplus must go, the newest stay", left)
	}
}

type fencedIndex struct{ store.PackIndex }

func (fencedIndex) BeginDelete(context.Context, string, []string, time.Time, time.Time, time.Time) ([]string, error) {
	return nil, meta.ErrRepoDeleted
}

func TestAWalkKeptAfterTheRepositoryWasDeletedLeavesNothing(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	shas := commitChain(t, w, 10, 100)
	svc := store.New(w.spy, fencedIndex{w.meta}, store.WithClock(w.clock), store.WithGrace(grace))
	if got, err := svc.CommitWalk(t.Context(), repo, shas[9], 1000, 4<<20, nil); err != nil || len(got) != 10 {
		t.Fatalf("walk: %d commits, %v", len(got), err)
	}
	store.WaitForKeptWalks(svc)
	if got := walkNames(t, w); len(got) != 0 {
		t.Fatalf("kept walks %v after the repository was deleted", got)
	}
	before := w.spy.reads.Load()
	if _, err := svc.CommitWalk(t.Context(), repo, shas[9], 1000, 4<<20, nil); err != nil {
		t.Fatal(err)
	}
	if w.spy.reads.Load()-before <= 1 {
		t.Fatal("the answer of a deleted repository was served from memory")
	}
}

type failingFence struct{ store.PackIndex }

func (failingFence) BeginDelete(context.Context, string, []string, time.Time, time.Time, time.Time) ([]string, error) {
	return nil, errors.New("backend down")
}

func TestAWalkWhoseRepositoryCheckFailsIsRemovedAndNotServedFromMemory(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	shas := commitChain(t, w, 10, 100)
	svc := store.New(w.spy, failingFence{w.meta}, store.WithClock(w.clock), store.WithGrace(grace))
	if got, err := svc.CommitWalk(t.Context(), repo, shas[9], 1000, 4<<20, nil); err != nil || len(got) != 10 {
		t.Fatalf("walk: %d commits, %v", len(got), err)
	}
	store.WaitForKeptWalks(svc)
	if got := walkNames(t, w); len(got) != 0 {
		t.Fatalf("kept walks %v after a failed repository check", got)
	}
}

func TestMaintenanceContinuesPruningWhereTheLastPassStopped(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	commitChain(t, w, 3, 10)
	prefix := "repos/native/" + base64.RawURLEncoding.EncodeToString([]byte(repo.Path)) + "/walks/"
	for i := range 10_100 {
		n := fmt.Sprintf("%s%040x.1000.4194304", prefix, i)
		if _, err := w.mem.Create(t.Context(), n, []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := w.svc.Maintain(t.Context(), repo); err != nil {
			t.Fatal(err)
		}
	}
	if left := walkNames(t, w); len(left) != 0 {
		t.Fatalf("%d objects without a valid header are left after two passes over 10100", len(left))
	}
}

type gatedWalkBucket struct {
	bucket.Store
	reached chan struct{}
	release chan struct{}
}

func (g *gatedWalkBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	b, err := g.Store.GetRange(ctx, key, off, n)
	if strings.Contains(key, "/walks/") {
		select {
		case g.reached <- struct{}{}:
			<-g.release
		default:
		}
	}
	return b, err
}

func TestAKeptWalkReadWhileTheRepositoryIsForgottenIsNotKeptInMemory(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	shas := commitChain(t, w, 10, 100)
	first := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	if _, err := first.CommitWalk(t.Context(), repo, shas[9], 1000, 4<<20, nil); err != nil {
		t.Fatal(err)
	}
	store.WaitForKeptWalks(first)
	g := &gatedWalkBucket{Store: w.spy, reached: make(chan struct{}, 1), release: make(chan struct{})}
	svc := store.New(g, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	done := make(chan error, 1)
	go func() {
		_, err := svc.CommitWalk(t.Context(), repo, shas[9], 1000, 4<<20, nil)
		done <- err
	}()
	<-g.reached
	svc.Forget(repo, nil)
	close(g.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, n := range walkNames(t, w) {
		ver, err := w.mem.Version(t.Context(), n)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.mem.Delete(t.Context(), n, ver); err != nil {
			t.Fatal(err)
		}
	}
	before := w.spy.reads.Load()
	if _, err := svc.CommitWalk(t.Context(), repo, shas[9], 1000, 4<<20, nil); err != nil {
		t.Fatal(err)
	}
	if w.spy.reads.Load() == before {
		t.Fatal("a walk that was read before the repository was forgotten was served from memory afterwards")
	}
}

type layerGauge struct {
	bucket.Store
	cur, most atomic.Int64
}

func (g *layerGauge) enter(n int64) func() {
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
	return func() { g.cur.Add(-n) }
}

func (g *layerGauge) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/layers/") || strings.HasSuffix(key, ".idx") {
		defer g.enter(1)()
	}
	return g.Store.Get(ctx, key)
}

func TestLayerLoadsOfAWalkHoldTheReadBudget(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	var shas []gitpack.SHA
	for i := range 12 {
		h, s := commitObjects(fmt.Sprintf("l%d", i), 40)
		importCommits(t, w, append(h, gitpack.Object{Type: gitpack.Tree}))
		shas = append(shas, s[39])
	}
	g := &layerGauge{Store: w.spy}
	svc := store.New(g, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithRawReadBudget(1<<10))
	if _, err := svc.CommitWalk(t.Context(), repo, shas[11], 1000, 4<<20, nil); err != nil {
		t.Fatal(err)
	}
	if most := g.most.Load(); most > 1 {
		t.Fatalf("%d layer reads were in flight at once, want 1: a layer load holds 3 times its length of a read budget that admits one", most)
	}
}
