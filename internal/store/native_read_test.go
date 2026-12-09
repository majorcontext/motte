package store_test

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

type recordReads struct {
	bucket.Store
	mu   sync.Mutex
	offs []int64
}

func (b *recordReads) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.HasSuffix(key, ".npack") {
		b.mu.Lock()
		b.offs = append(b.offs, off)
		b.mu.Unlock()
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func nativeBlobs(t *testing.T, w *world, n int) ([]gitpack.SHA, map[gitpack.SHA][]byte) {
	t.Helper()
	data := map[gitpack.SHA][]byte{}
	var objs []gitpack.Object
	for i := range n {
		objs = append(objs, blob(noise(uint64(100+i), 2500)))
	}
	names, err := w.svc.PutObjects(t.Context(), repo, append(objs, blob([]byte{})))
	if err != nil {
		t.Fatal(err)
	}
	for i, sha := range names {
		data[sha] = append(objs, blob([]byte{}))[i].Data
	}
	return names, data
}

func TestARecordReadAheadSurvivesAReloadOfItsLayer(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.svc = store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	names, data := nativeBlobs(t, w, 100)
	reads := &recordReads{Store: w.mem}
	svc := store.New(reads, w.meta, store.WithRangeCache(0))
	rd, err := svc.Reader(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	rd.Prefetch(t.Context(), names)
	store.DropLayers(svc)
	runtime.GC()
	reads.offs = nil
	for _, sha := range names {
		if _, got, err := rd.Get(t.Context(), sha); err != nil || string(got) != string(data[sha]) {
			t.Fatalf("read of %s after the reload: %d bytes, %v", sha, len(got), err)
		}
	}
	var record int
	for _, off := range reads.offs {
		if off < 100*2500-32<<10 {
			record++
		}
	}
	if record == len(reads.offs) {
		t.Fatalf("the reads after the drop read no tail: the layer did not reload")
	}
	if record > 0 {
		t.Errorf("the reads after the reload made %d record reads of %d reads: the read ahead must answer them", record, len(reads.offs))
	}
	if st := svc.NativeStats(); st.AheadReads != 101 || st.BodyReads != 0 {
		t.Errorf("record reads from the read ahead %d and of the body %d, want 101 and 0", st.AheadReads, st.BodyReads)
	}
	cold := store.New(w.mem, w.meta)
	if _, _, err := cold.Get(t.Context(), repo, names[0]); err != nil || cold.NativeStats().BodyReads != 1 || cold.NativeStats().AheadReads != 0 {
		t.Errorf("a read with no read ahead: %+v, %v; want one body read", cold.NativeStats(), err)
	}
}

func TestACopyOfNativeRecordsStopsOnItsReservationAndOnDamage(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.svc = store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	names, _ := nativeBlobs(t, w, 20)
	stop := errors.New("stop")
	rd, err := w.cold().Reader(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	if err := rd.Copy(t.Context(), names, 0, nil, func(gitpack.SHA, *gitpack.Raw) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if st := rd.NativeStatsForTest(); st.CopyRuns != 1 || st.CopyRunBytes != 20*2500 || st.CopyObjects != 21 || st.CopyBytes != 20*2500 {
		t.Errorf("a copy of 21 contiguous records: %+v, want 1 run of %d bytes and 21 objects", st, 20*2500)
	}
	calls := 0
	err = rd.Copy(t.Context(), names, 0, func(int64) error { return stop }, func(gitpack.SHA, *gitpack.Raw) error { calls++; return nil })
	if st := rd.NativeStatsForTest(); !errors.Is(err, stop) || calls != 0 || st.CopyObjects != 21 || st.CopyBytes != 20*2500 {
		t.Errorf("a copy whose reservation fails: %v after %d objects, %+v; want the error before any object", err, calls, st)
	}
	sizes := []int{1000, 900 << 10, 1000, 900 << 10, 1000}
	var objs []gitpack.Object
	for i, n := range sizes {
		objs = append(objs, blob(noise(uint64(200+i), n)))
	}
	big, err := w.svc.PutObjects(t.Context(), repo, objs)
	if err != nil {
		t.Fatal(err)
	}
	if rd, err = w.cold().Reader(t.Context(), repo); err != nil {
		t.Fatal(err)
	}
	var largest int64
	wholes := 0
	err = rd.Copy(t.Context(), big, 0, func(n int64) error { largest = max(largest, n); return nil }, func(sha gitpack.SHA, raw *gitpack.Raw) error {
		if raw != nil && raw.Whole != nil && gitpack.Hash(raw.Type, raw.Whole) == sha {
			wholes++
		}
		return nil
	})
	if err != nil || wholes != len(sizes) || largest != 900<<10 {
		t.Errorf("a copy of records near the run bound: %d of %d whole, largest %d, %v", wholes, len(sizes), largest, err)
	}
	for k, b := range w.mem.m {
		if strings.HasSuffix(k, ".npack") {
			b[16+100] ^= 1
		}
	}
	rd, err = w.cold().Reader(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	before := rd.NativeStatsForTest().Corruptions
	err = rd.Copy(t.Context(), names, 0, nil, func(sha gitpack.SHA, raw *gitpack.Raw) error {
		if raw == nil {
			_, _, err := rd.Get(t.Context(), sha)
			return err
		}
		if gitpack.Hash(raw.Type, raw.Whole) != sha {
			t.Errorf("the copy gave the wrong bytes for %s", sha)
		}
		return nil
	})
	if n := rd.NativeStatsForTest().Corruptions - before; !errors.Is(err, store.ErrInvalid) || n != 2 {
		t.Errorf("a copy of a damaged record: %v with %d corruptions, want ErrInvalid with 2: the copy and the read", err, n)
	}
}

func TestACopyCountsANativeRunReadAheadOfAFailedObject(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.svc = store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	var names []gitpack.SHA
	for i := range 2 {
		ns, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{blob(noise(uint64(900+i), 2500))})
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, ns...)
	}
	var bytes int64
	for _, l := range w.manifest().Layers {
		bytes += l.Bytes
	}
	if st := w.svc.NativeStats(); st.Writes != 2 || st.WriteObjects != 2 || st.WriteBytes != bytes {
		t.Errorf("two native writes: %+v, want 2 writes of 2 objects and %d bytes", st, bytes)
	}
	synctest.Test(t, func(t *testing.T) {
		svc := store.New(w.mem, w.meta, store.WithRangeCache(0))
		rd, err := svc.Reader(t.Context(), repo)
		if err != nil {
			t.Fatal(err)
		}
		stop := errors.New("stop")
		err = rd.Copy(t.Context(), names, 4<<20, nil, func(gitpack.SHA, *gitpack.Raw) error { synctest.Wait(); return stop })
		if st := svc.NativeStats(); !errors.Is(err, stop) || st.CopyRuns != 2 || st.CopyRunBytes != 5000 || st.CopyObjects != 0 {
			t.Errorf("a copy that stops at its first object after two run reads: %v, %+v; want 2 runs of 5000 bytes and no object", err, st)
		}
	})
}

func TestACommitWalkOverANativeLayerReadsItsCommitsAheadByTheGraph(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.svc = store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	history, shas := commitObjects("h", 600)
	if _, err := w.svc.PutObjects(t.Context(), repo, append(history, gitpack.Object{Type: gitpack.Tree})); err != nil {
		t.Fatal(err)
	}
	if got := w.classes(); len(got) != 1 || got[0] != "n" {
		t.Fatalf("layer classes %q, want one native layer", got)
	}
	bound := int64(4 << 20)
	walk := func(t *testing.T, limit int, grow func(int64, int64) error, opts ...store.Option) int64 {
		t.Helper()
		reads := &spy{Store: w.mem}
		bound--
		got, err := store.New(reads, w.meta, opts...).CommitWalk(t.Context(), repo, shas[599], limit, bound, grow)
		if err != nil || len(got) != limit {
			t.Fatalf("walk: %d commits, %v", len(got), err)
		}
		for i, c := range got {
			if c.SHA != shas[599-i] || !bytes.Equal(c.Data, history[i].Data) {
				t.Fatalf("commit %d of the walk is %s, want %s with its bytes", i, c.SHA, shas[599-i])
			}
		}
		return reads.reads.Load()
	}
	t.Run("read ahead", func(t *testing.T) {
		if n := walk(t, 600, nil); n > 24 {
			t.Fatalf("a walk of 600 commits of one native layer made %d bucket reads, want at most 24: a read of a page and a record for each commit is the cost", n)
		}
	})
	t.Run("small read budget", func(t *testing.T) {
		if n := walk(t, 600, nil, store.WithReadBudget(store.MinReadBudget)); n > 24 {
			t.Fatalf("%d bucket reads with the least read budget, want at most 24", n)
		}
	})
	t.Run("refused charge", func(t *testing.T) {
		refuse := func(_, footprint int64) error {
			if footprint >= store.WalkAheadCharge {
				return errors.New("refused")
			}
			return nil
		}
		if n := walk(t, 600, refuse); n < 300 {
			t.Fatalf("a walk whose grow refused the read-ahead made %d bucket reads, want the reads of a walk with no read-ahead", n)
		}
	})
	t.Run("limit", func(t *testing.T) { walk(t, 5, nil) })
	t.Run("background refusal", func(t *testing.T) {
		reads := &spy{Store: w.mem}
		pre := store.New(reads, w.meta, store.WithMemoryBudget(2<<20))
		pre.KeepWalk(repo, "main", 1, shas[599])
		pre.WaitKept()
		if n := reads.reads.Load(); n < 300 {
			t.Fatalf("a precompute whose budget refused the read-ahead made %d bucket reads, want the reads of a walk with no read-ahead", n)
		}
		kept := &spy{Store: w.mem}
		got, err := store.New(kept, w.meta).CommitWalk(t.Context(), repo, shas[599], 1000, 4<<20, nil)
		if err != nil || len(got) != 600 || got[599].SHA != shas[0] || kept.reads.Load() != 1 {
			t.Fatalf("the walk kept by the precompute: %d commits, %d reads, %v", len(got), kept.reads.Load(), err)
		}
	})
}

func TestACommitWalkOverAGitLayerAndANativeLayerAboveIt(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	history, shas := commitObjects("m", 400)
	if _, err := w.svc.PutObjects(t.Context(), repo, append(history[200:], gitpack.Object{Type: gitpack.Tree})); err != nil {
		t.Fatal(err)
	}
	native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	if _, err := native.PutObjects(t.Context(), repo, history[:200]); err != nil {
		t.Fatal(err)
	}
	if got := w.classes(); len(got) != 2 || got[0] == got[1] {
		t.Fatalf("layer classes %q, want a git layer and a native layer", got)
	}
	got, err := store.New(w.mem, w.meta).CommitWalk(t.Context(), repo, shas[399], 400, 4<<20, nil)
	if err != nil || len(got) != 400 {
		t.Fatalf("walk: %d commits, %v", len(got), err)
	}
	for i, c := range got {
		if c.SHA != shas[399-i] || !bytes.Equal(c.Data, history[i].Data) {
			t.Fatalf("commit %d of the walk is %s, want %s", i, c.SHA, shas[399-i])
		}
	}
}

func TestTheReadAheadOfAWalkStaysInsideItsBounds(t *testing.T) {
	t.Parallel()
	sha := func(i int) gitpack.SHA { return gitpack.SHA{byte(i >> 8), byte(i), 1} }
	merge := make([]gitpack.SHA, 0, 2001)
	for i := 1; i <= 1000; i++ {
		merge = append(merge, sha(i), sha(i))
	}
	probes := 0
	parents := func(c gitpack.SHA) ([]gitpack.SHA, bool) {
		probes++
		switch {
		case c == sha(0):
			return merge, true
		case c == sha(1):
			return nil, false
		}
		return []gitpack.SHA{sha(0)}, true
	}
	batch := store.AheadBatch(sha(0), 2000, parents)
	if len(batch) != 257 || probes != 257 {
		t.Fatalf("a merge of 1000 parents, each named twice, gave a batch of %d after %d probes, want 257 and 257: the 512 names that a plan queues hold 256 commits", len(batch), probes)
	}
	seen := map[gitpack.SHA]bool{}
	for _, c := range batch {
		if seen[c] {
			t.Fatalf("%s is twice in the batch", c)
		}
		seen[c] = true
	}
	if !seen[sha(2)] {
		t.Fatal("a failed probe of one parent ended the batch")
	}
	if n := len(store.AheadBatch(sha(0), 256, parents)); n != 256 {
		t.Fatalf("a batch of %d, want the 256 that the caller asked for", n)
	}
}

type chunkGate struct {
	bucket.Store
	held    atomic.Int64
	release chan struct{}
}

func (g *chunkGate) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.HasSuffix(key, ".npack") && n >= 256<<10 {
		g.held.Add(1)
		<-g.release
	}
	return g.Store.GetRange(ctx, key, off, n)
}

func TestALargeNativeObjectReadsItsChunksFourAtATime(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.svc = store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	data := slices.Concat(noise(77, 3<<20), bytes.Repeat([]byte("a"), 1<<20), noise(78, 2<<20+123))
	names, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{blob(data)})
	if err != nil {
		t.Fatal(err)
	}
	get := func(ctx context.Context, b bucket.Store) error {
		_, d, err := store.New(b, w.meta).Get(ctx, repo, names[0])
		if err == nil && !bytes.Equal(d, data) {
			err = errors.New("wrong bytes")
		}
		return err
	}
	synctest.Test(t, func(t *testing.T) {
		g := &chunkGate{Store: w.mem, release: make(chan struct{})}
		done := make(chan error, 1)
		go func() { done <- get(t.Context(), g) }()
		synctest.Wait()
		if n := g.held.Load(); n != 4 {
			t.Errorf("%d chunk reads at once, want 4", n)
		}
		close(g.release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		g := &chunkGate{Store: w.mem, release: make(chan struct{})}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- get(ctx, g) }()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("a cancelled read: %v, want context.Canceled", err)
		}
		if n := g.held.Load(); n != 4 {
			t.Errorf("%d bucket reads held after the return, want the 4 shared reads still in flight", n)
		}
		close(g.release)
	})
	w.flip(".npack", data[4<<20:4<<20+64])
	if err := get(t.Context(), w.mem); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("a damaged chunk: %v, want ErrInvalid", err)
	}
}
