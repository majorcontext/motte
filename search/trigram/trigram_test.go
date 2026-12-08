package trigram_test

import (
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/internal/bucket/mem"
	"github.com/majorcontext/motte/internal/searchmeta/pubtest"
	"github.com/majorcontext/motte/mtsx"
	"github.com/majorcontext/motte/search"
	"github.com/majorcontext/motte/search/scan"
	"github.com/majorcontext/motte/search/searchtest"
	"github.com/majorcontext/motte/search/trigram"
)

var keys atomic.Int64

func job(store bucket.Store, pub trigram.Publisher, tree search.Tree, blobs search.Blobs) *trigram.Job {
	return &trigram.Job{
		Build:  trigram.Builder{Store: store, Blobs: blobs, Scratch: func() mtsx.Scratch { return &mtsx.MemScratch{} }, RunLimit: 64 << 10},
		Pub:    pub,
		Ref:    "main",
		Tree:   tree,
		Diff:   trigram.TreeDiff(tree),
		NewKey: func() string { return fmt.Sprintf("layers/%d", keys.Add(1)) },
	}
}

type adapter struct {
	tree  search.Tree
	blobs search.Blobs
	store bucket.Store
	mu    sync.Mutex
	pubs  map[string]*trigram.MemPublisher
	cur   *trigram.MemPublisher
	gen   int64
}

func (a *adapter) Candidates(ctx context.Context, tree string, q *search.Query) (search.Stream, error) {
	a.mu.Lock()
	pub, ok := a.pubs[tree]
	if !ok {
		pub = &trigram.MemPublisher{}
		a.pubs[tree], a.cur = pub, pub
		if _, err := job(a.store, pub, a.tree, a.blobs).Update(ctx, tree, 1); err != nil {
			a.mu.Unlock()
			return nil, err
		}
	}
	a.mu.Unlock()
	return (&trigram.Index{Store: a.store, Pub: pub, Ref: "main"}).Candidates(ctx, tree, q)
}

func (a *adapter) Update(ctx context.Context, tree string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.gen++
	if _, err := job(a.store, a.cur, a.tree, a.blobs).Update(ctx, tree, a.gen+1); err != nil {
		return err
	}
	a.pubs[tree] = a.cur
	return nil
}

func TestMemPublisher(t *testing.T) {
	t.Parallel()
	pubtest.Run(t, func(_ *testing.T, clk *quartz.Mock) (trigram.Publisher, pubtest.Retired) {
		p := &trigram.MemPublisher{Now: func() time.Time { return clk.Now() }}
		return p, p
	})
}

func TestTrigram(t *testing.T) {
	t.Parallel()
	searchtest.Run(t, func(_ *testing.T, tree search.Tree, blobs search.Blobs) search.Index {
		return &adapter{tree: tree, blobs: blobs, store: mem.New(), pubs: map[string]*trigram.MemPublisher{}}
	})
}

type source struct {
	mu    sync.Mutex
	trees map[string][]search.Entry
	blobs map[string][]byte
	skip  string
	twice bool
}

type entries struct{ rest []search.Candidate }

func (e *entries) Next(context.Context) ([]search.Candidate, error) {
	n := min(len(e.rest), 100)
	w := e.rest[:n]
	e.rest = e.rest[n:]
	return w, nil
}

func (e *entries) Close() {}

func (s *source) Files(_ context.Context, tree string) (search.Stream, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var cs []search.Candidate
	for _, e := range s.trees[tree] {
		cs = append(cs, search.Candidate{Entry: e})
	}
	return &entries{rest: cs}, nil
}

func (s *source) Blobs(_ context.Context, ids []string, fn func(int, []byte) error) error {
	s.mu.Lock()
	skip, twice := s.skip, s.twice
	s.mu.Unlock()
	for i, id := range ids {
		if id == skip {
			continue
		}
		if err := fn(i, s.blobs[id]); err != nil {
			return err
		}
		if twice {
			if err := fn(i, s.blobs[id]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *source) add(files map[string]string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var es []search.Entry
	for _, p := range slices.Sorted(maps.Keys(files)) {
		id := fmt.Sprintf("%x", sha1.Sum([]byte(files[p])))
		s.blobs[id] = []byte(files[p])
		es = append(es, search.Entry{Path: p, Blob: id, Size: int64(len(files[p]))})
	}
	tree := fmt.Sprintf("%040x", len(s.trees)+1)
	s.trees[tree] = es
	return tree
}

func newSource() *source {
	return &source{trees: map[string][]search.Entry{}, blobs: map[string][]byte{}}
}

func corpus(n int) map[string]string {
	files := map[string]string{}
	for i := range n {
		files[fmt.Sprintf("d%d/f%04d.txt", i%7, i)] = fmt.Sprintf("alpha %d beta\nkappa_%d\n", i, i%13)
	}
	return files
}

var patterns = []search.Request{
	{Pattern: `kappa_1\d*`, Regex: true, Limit: search.MaxLimit},
	{Pattern: `(?:x|kappa_1)`, Regex: true, Limit: search.MaxLimit},
	{Pattern: "beta", Limit: search.MaxLimit},
}

func answer(idx search.Index, src *source, tree string, req search.Request) (search.Result, error) {
	q, err := search.Compile(req)
	if err != nil {
		return search.Result{}, err
	}
	s, err := idx.Candidates(context.Background(), tree, q)
	if err != nil {
		return search.Result{}, err
	}
	res, err := search.Verify(context.Background(), src, nil, s, q, time.Time{})
	res.Verified, res.Last = 0, ""
	return res, err
}

func agrees(t *testing.T, idx search.Index, src *source, tree, what string) {
	t.Helper()
	for _, req := range patterns {
		got, err := answer(idx, src, tree, req)
		want, _ := answer(scan.New(src), src, tree, req)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%s, %q: the index does not agree with a scan of the tree: %v", what, req.Pattern, err)
		}
	}
}

type crashing struct {
	*trigram.MemPublisher
	failSwap  func(retired []string) bool
	delay     func()
	swapCalls atomic.Int32
}

func (c *crashing) Swap(ctx context.Context, ref string, gen int64, next trigram.State, retired []string, notAfter time.Time) error {
	c.swapCalls.Add(1)
	if c.failSwap != nil && c.failSwap(retired) {
		c.failSwap = nil
		return errors.New("crashed before the publish")
	}
	if c.delay != nil {
		c.delay()
	}
	return c.MemPublisher.Swap(ctx, ref, gen, next, retired, notAfter)
}

type failStore struct {
	bucket.Store
	creates atomic.Int32
	at      atomic.Int32
	early   error
	before  func()
	after   func()
}

func (f *failStore) CreateFrom(ctx context.Context, key string, r io.Reader) (bool, error) {
	if f.early != nil {
		return false, f.early
	}
	if n := f.creates.Add(1); n == f.at.Load() {
		_, _ = io.Copy(io.Discard, r)
		return false, errors.New("crashed while writing")
	}
	if f.before != nil {
		f.before()
	}
	created, err := f.Store.CreateFrom(ctx, key, r)
	if f.after != nil {
		f.after()
	}
	return created, err
}

func TestCrashesLeaveTheOldStateAuthoritativeAndTheirFilesRetired(t *testing.T) {
	t.Parallel()
	src := newSource()
	files := corpus(400)
	store := &failStore{Store: mem.New()}
	pub := &crashing{MemPublisher: &trigram.MemPublisher{}}
	j := job(store, pub, src, src)
	if _, err := j.Update(context.Background(), src.add(files), 1); err != nil {
		t.Fatal(err)
	}
	merges, crashes := 0, 0
	for step := 2; step <= 3*trigram.MergeAt; step++ {
		files[fmt.Sprintf("d0/f%04d.txt", step)] = fmt.Sprintf("kappa_1%d changed %d\n", step, step)
		delete(files, fmt.Sprintf("d1/f%04d.txt", step+100))
		tree := src.add(files)
		before, _ := pub.Load(context.Background(), "main")
		switch step {
		case 3:
			pub.failSwap = func([]string) bool { return true }
		case 5:
			store.at.Store(store.creates.Load() + 1)
		case 2 * trigram.MergeAt:
			pub.failSwap = func(retired []string) bool { return len(retired) > 1 }
		case 2*trigram.MergeAt + 2:
			pub.failSwap = func(retired []string) bool { return false }
			store.at.Store(-1)
		}
		out, err := j.Update(context.Background(), tree, int64(step))
		after, _ := pub.Load(context.Background(), "main")
		if err != nil {
			crashes++
			if after.Generation != before.Generation || out.Published || len(out.Retired) != 0 {
				t.Fatalf("step %d: a failed update changed the state or retired %v", step, out.Retired)
			}
			onlyNamed(t, pub, store, step)
			agrees(t, &trigram.Index{Store: store, Pub: pub, Ref: "main"}, src, before.Tree, fmt.Sprintf("step %d after a crash", step))
			continue
		}
		if out.Merged {
			merges++
		}
		onlyNamed(t, pub, store, step)
		agrees(t, &trigram.Index{Store: store, Pub: pub, Ref: "main"}, src, tree, fmt.Sprintf("step %d", step))
	}
	if merges < 2 || crashes < 3 {
		t.Errorf("%d merges and %d crashes, want at least 2 and 3", merges, crashes)
	}
}

func onlyNamed(t *testing.T, pub *crashing, store bucket.Store, step int) {
	t.Helper()
	if _, err := pub.Collect(context.Background(), removeFrom(store), time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	st, _ := pub.Load(context.Background(), "main")
	named := map[string]bool{}
	for _, l := range st.Layers {
		named[l.Key] = true
	}
	stored, err := store.List(context.Background(), "layers/", "", 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range stored {
		if !named[k] {
			t.Errorf("step %d: %s stays after the collector, and the state does not name it", step, k)
		}
	}
	if len(stored) != len(st.Layers) {
		t.Errorf("step %d: %d layer files for a state of %d layers", step, len(stored), len(st.Layers))
	}
}

func TestTwoMovesThatRaceKeepTheIndexOfTheTreeThatItNames(t *testing.T) {
	t.Parallel()
	src := newSource()
	files := corpus(200)
	store, pub := mem.New(), &trigram.MemPublisher{}
	if _, err := job(store, pub, src, src).Update(context.Background(), src.add(files), 1); err != nil {
		t.Fatal(err)
	}
	files["d0/f0001.txt"] = "kappa_1 b\n"
	b := src.add(files)
	files["d1/f0002.txt"] = "kappa_1 c\n"
	delete(files, "d2/f0003.txt")
	c := src.add(files)
	var wg sync.WaitGroup
	for i, tree := range []string{b, c} {
		wg.Go(func() {
			for {
				_, err := job(store, pub, src, src).Update(context.Background(), tree, int64(i+2))
				if !errors.Is(err, trigram.ErrConflict) {
					if err != nil {
						t.Error(err)
					}
					return
				}
			}
		})
	}
	wg.Wait()
	st, _ := pub.Load(context.Background(), "main")
	if st.Tree != c {
		t.Errorf("the state names %s after the newer move to %s", st.Tree, c)
	}
	agrees(t, &trigram.Index{Store: store, Pub: pub, Ref: "main"}, src, st.Tree, "after two racing moves")
	if out, err := job(store, pub, src, src).Update(context.Background(), b, 2); err != nil || out.Published {
		t.Errorf("a stale move published: %v", err)
	}
}

func TestLimitsDecideBetweenADeltaAMergeAndABase(t *testing.T) {
	t.Parallel()
	src := newSource()
	files := corpus(300)
	store, pub := mem.New(), &trigram.MemPublisher{}
	j := job(store, pub, src, src)
	j.Limits = trigram.Limits{MergeAt: 3, MaxDiff: 5, MaxHidden: 12}
	if _, err := j.Update(context.Background(), src.add(files), 1); err != nil {
		t.Fatal(err)
	}
	type want struct{ base, merged bool }
	for step, w := range []want{{}, {}, {false, true}, {}, {base: true}, {}, {base: true}} {
		n := 1
		switch step {
		case 4:
			n = 6
		case 6:
			n = 140
		}
		for i := range n {
			files[fmt.Sprintf("d%d/f%04d.txt", i%7, (i*7+step)%300)] = fmt.Sprintf("kappa_1 step %d %d\n", step, i)
		}
		tree := src.add(files)
		out, err := j.Update(context.Background(), tree, int64(step+2))
		if err != nil || out.Base != w.base || out.Merged != w.merged {
			t.Fatalf("step %d: base %v merged %v, want %+v: %v", step, out.Base, out.Merged, w, err)
		}
		agrees(t, &trigram.Index{Store: store, Pub: pub, Ref: "main"}, src, tree, fmt.Sprintf("limits step %d", step))
	}
}

func TestBadBlobCallbacksAndUploadsPublishNothing(t *testing.T) {
	t.Parallel()
	src := newSource()
	tree := src.add(corpus(30))
	for name, setup := range map[string]func(*source, *failStore){
		"missing":   func(s *source, _ *failStore) { s.skip = s.trees[tree][3].Blob },
		"twice":     func(s *source, _ *failStore) { s.twice = true },
		"cancelled": func(_ *source, f *failStore) { f.early = context.Canceled },
	} {
		s := &source{trees: src.trees, blobs: src.blobs}
		store := &failStore{Store: mem.New()}
		setup(s, store)
		pub := &trigram.MemPublisher{}
		_, err := job(store, pub, s, s).Update(context.Background(), tree, 1)
		st, _ := pub.Load(context.Background(), "main")
		if err == nil || st.Generation != 0 || (name == "cancelled" && !errors.Is(err, context.Canceled)) {
			t.Errorf("%s: %v, generation %d", name, err, st.Generation)
		}
	}
}

func TestADamagedLayerIsRefused(t *testing.T) {
	t.Parallel()
	src := newSource()
	tree := src.add(corpus(50))
	store, pub := mem.New(), &trigram.MemPublisher{}
	if _, err := job(store, pub, src, src).Update(context.Background(), tree, 1); err != nil {
		t.Fatal(err)
	}
	st, _ := pub.Load(context.Background(), "main")
	st.Layers[0].ID.Checksum++
	if err := pub.Swap(context.Background(), "main", st.Generation, st, nil, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if _, err := answer(&trigram.Index{Store: store, Pub: pub, Ref: "main"}, src, tree, patterns[0]); !errors.Is(err, mtsx.ErrCorrupt) {
		t.Errorf("a layer that the state does not name: %v", err)
	}
}

type budget struct {
	mu                sync.Mutex
	limit, held, peak int64
}

func (b *budget) charge(n int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > 0 && b.held+n > b.limit {
		return errors.New("over budget")
	}
	b.held += n
	b.peak = max(b.peak, b.held)
	return nil
}

func TestQueriesStayInsideTheirBudget(t *testing.T) {
	t.Parallel()
	src := newSource()
	files := corpus(3000)
	tree := src.add(files)
	store, pub := mem.New(), &trigram.MemPublisher{}
	j := job(store, pub, src, src)
	b := &budget{limit: 256 << 20}
	j.Build.Charge = b.charge
	if _, err := j.Update(context.Background(), tree, 1); err != nil || b.held != 0 {
		t.Fatalf("base: %v, held %d", err, b.held)
	}
	files["d0/f0000.txt"] = "kappa_1 x\n"
	next := src.add(files)
	if _, err := j.Update(context.Background(), next, 2); err != nil || b.held != 0 {
		t.Fatalf("delta: %v, held %d", err, b.held)
	}
	agrees(t, &trigram.Index{Store: store, Pub: pub, Ref: "main", PostingCap: 4}, src, next, "postings over their cap")
	for _, limit := range []int64{1 << 10, 64 << 10, 4 << 20, 16 << 20} {
		qb := &budget{limit: limit}
		idx := &trigram.Index{Store: store, Pub: pub, Ref: "main", Charge: qb.charge}
		for _, req := range patterns {
			got, err := answer(idx, src, next, req)
			want, _ := answer(scan.New(src), src, next, req)
			if (err == nil && !reflect.DeepEqual(got, want)) || qb.held != 0 || qb.peak > limit {
				t.Errorf("budget %d, %q: %v, held %d, peak %d", limit, req.Pattern, err, qb.held, qb.peak)
			}
		}
	}
}

func TestAMalformedStateIsRefused(t *testing.T) {
	t.Parallel()
	src := newSource()
	tree := src.add(corpus(20))
	store, pub := mem.New(), &trigram.MemPublisher{}
	if err := pub.Swap(context.Background(), "main", 0, trigram.State{Tree: tree, RefGen: 1}, nil, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if _, err := answer(&trigram.Index{Store: store, Pub: pub, Ref: "main"}, src, tree, patterns[0]); !errors.Is(err, mtsx.ErrCorrupt) {
		t.Errorf("query of a state with no layers: %v", err)
	}
	out, err := job(store, pub, src, src).Update(context.Background(), tree, 2)
	if err != nil || !out.Published || !out.Base || len(out.Retired) != 0 {
		t.Fatalf("job over a state with no layers: %v, %+v", err, out)
	}
	agrees(t, &trigram.Index{Store: store, Pub: pub, Ref: "main"}, src, tree, "after a base replaced a state with no layers")
}

func TestARepairPublishesOnlyOverTheStateThatItObserved(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	src := newSource()
	tree := src.add(corpus(20))
	store, pub := mem.New(), &trigram.MemPublisher{}
	j := job(store, pub, src, src)
	if _, err := j.Update(ctx, tree, 1); err != nil {
		t.Fatal(err)
	}
	st, _ := pub.Load(ctx, "main")
	if out, err := j.Repair(ctx, tree, 1, trigram.Damage{Generation: st.Generation - 1, Keys: []string{"layers/gone"}}); err != nil || out.Published || !out.Superseded {
		t.Fatalf("a repair of an older state whose layers are gone: %v, %+v", err, out)
	}
	out, err := j.Repair(ctx, tree, 1, trigram.Damage{Generation: st.Generation - 1, Keys: []string{st.Layers[0].Key}})
	next, _ := pub.Load(ctx, "main")
	if err != nil || !out.Published || !out.Base || next.Generation != st.Generation+1 || next.RefGen != 1 || !slices.Equal(out.Retired, []string{st.Layers[0].Key}) {
		t.Fatalf("a repair of the state that it observed: %v, %+v, %+v", err, out, next)
	}
	agrees(t, &trigram.Index{Store: store, Pub: pub, Ref: "main"}, src, tree, "after a repair")
}

func TestTheNamedPathLimitHoldsAcrossDeltasAndMerges(t *testing.T) {
	t.Parallel()
	for _, mergeAt := range []int{8, 2} {
		src := newSource()
		files := corpus(100)
		store, pub := mem.New(), &trigram.MemPublisher{}
		j := job(store, pub, src, src)
		j.Limits = trigram.Limits{MergeAt: mergeAt, MaxHidden: 6}
		if _, err := j.Update(context.Background(), src.add(files), 1); err != nil {
			t.Fatal(err)
		}
		for step, n := range []int{3, 3, 1} {
			for i := range n {
				files[fmt.Sprintf("d%d/f%04d.txt", i, step*10+i)] = fmt.Sprintf("kappa_1 %d %d\n", step, i)
			}
			before, _ := pub.Load(context.Background(), "main")
			named := 0
			for _, l := range before.Layers[1:] {
				named += l.Names
			}
			out, err := j.Update(context.Background(), src.add(files), int64(step+2))
			if err != nil || out.Base != (named+n > 6) {
				t.Errorf("merge at %d, step %d: %d named and %d changes gave base %v: %v", mergeAt, step, named, n, out.Base, err)
			}
		}
	}
}

func TestJobsStayInsideTheirBudget(t *testing.T) {
	t.Parallel()
	src := newSource()
	files := corpus(200)
	base := src.add(files)
	for i := range 40 {
		files[fmt.Sprintf("d%d/f%04d.txt", i%7, i)] = fmt.Sprintf("kappa_1 moved %d\n", i)
	}
	next := src.add(files)
	for _, limit := range []int64{64 << 10, 4 << 20, 5 << 20, 6 << 20, 8 << 20, 64 << 20} {
		for _, mergeAt := range []int{8, 1} {
			store, pub := mem.New(), &trigram.MemPublisher{}
			if _, err := job(store, pub, src, src).Update(context.Background(), base, 1); err != nil {
				t.Fatal(err)
			}
			b := &budget{limit: limit}
			j := job(store, pub, src, src)
			j.Build.Charge, j.Limits = b.charge, trigram.Limits{MergeAt: mergeAt}
			out, err := j.Update(context.Background(), next, 2)
			st, _ := pub.Load(context.Background(), "main")
			if b.held != 0 || b.peak > limit || (err != nil && (out.Published || st.Tree != base)) || (err == nil && st.Tree != next) {
				t.Errorf("budget %d, merge at %d: %v, held %d, peak %d, state %s", limit, mergeAt, err, b.held, b.peak, st.Tree)
			}
		}
	}
}

func TestTheCollectorSparesTheFilesOfARunningJob(t *testing.T) {
	t.Parallel()
	src := newSource()
	files := corpus(60)
	first := src.add(files)
	files["d0/f0000.txt"] = "kappa_1 moved\n"
	second := src.add(files)
	for _, when := range []string{"before", "after"} {
		store := &failStore{Store: mem.New()}
		pub := &crashing{MemPublisher: &trigram.MemPublisher{}}
		collect := func() {
			if _, err := pub.Collect(context.Background(), removeFrom(store), time.Now().Add(-time.Minute)); err != nil {
				t.Error(err)
			}
		}
		if when == "before" {
			store.before = collect
		} else {
			store.after = collect
		}
		if _, err := job(store, pub, src, src).Update(context.Background(), first, 1); err != nil {
			t.Fatal(err)
		}
		agrees(t, &trigram.Index{Store: store, Pub: pub, Ref: "main"}, src, first, "collected "+when+" the upload")
		pub.failSwap = func([]string) bool { return true }
		if _, err := job(store, pub, src, src).Update(context.Background(), second, 2); err == nil {
			t.Fatal("the swap did not fail")
		}
		onlyNamed(t, pub, store, 2)
	}
	var mu sync.Mutex
	clock := time.Now()
	now := func() time.Time { mu.Lock(); defer mu.Unlock(); return clock }
	store := mem.New()
	pub := &crashing{MemPublisher: &trigram.MemPublisher{Now: now}}
	j := job(store, pub, src, src)
	j.Diff, j.Deadline, j.Now = nil, time.Minute, now
	if _, err := j.Update(context.Background(), first, 1); err != nil {
		t.Fatal(err)
	}
	pub.delay = func() { mu.Lock(); clock = clock.Add(2 * time.Minute); mu.Unlock() }
	if out, err := j.Update(context.Background(), second, 2); !errors.Is(err, trigram.ErrDeadline) || out.Published {
		t.Errorf("a swap delayed past the deadline: %v, published %v", err, out.Published)
	}
	pub.delay = nil
	if _, err := pub.Collect(context.Background(), removeFrom(store), now()); err != nil {
		t.Fatal(err)
	}
	onlyNamed(t, pub, store, 3)
	late := &failStore{Store: store}
	late.before = func() {
		mu.Lock()
		clock = clock.Add(3 * time.Minute)
		mu.Unlock()
		if _, err := pub.Collect(context.Background(), removeFrom(store), now().Add(-2*time.Minute)); err != nil {
			t.Error(err)
		}
	}
	j.Build.Store = late
	if out, err := j.Update(context.Background(), second, 3); !errors.Is(err, trigram.ErrDeadline) || out.Published {
		t.Errorf("an upload that ends after the grace: %v, published %v", err, out.Published)
	}
	late.before = nil
	onlyNamed(t, pub, store, 4)
	retires := 0
	pub.Fail = func([]string) error {
		if retires++; retires == 2 {
			return errors.New("crashed after the upload committed")
		}
		return nil
	}
	late.before = func() {
		mu.Lock()
		clock = clock.Add(3 * time.Minute)
		mu.Unlock()
		if _, err := pub.Collect(context.Background(), removeFrom(store), now().Add(-2*time.Minute)); err != nil {
			t.Error(err)
		}
	}
	if _, err := j.Update(context.Background(), second, 4); !errors.Is(err, trigram.ErrDeadline) {
		t.Errorf("a crash after a late upload: %v", err)
	}
	late.before, pub.Fail = nil, nil
	if _, err := pub.Collect(context.Background(), removeFrom(store), now().Add(-2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	onlyNamed(t, pub, store, 5)
	agrees(t, &trigram.Index{Store: store, Pub: pub, Ref: "main"}, src, first, "after a swap past its deadline")
}

func TestDefaultsAndTheSizeOfADelta(t *testing.T) {
	t.Parallel()
	src := newSource()
	files := corpus(10)
	store, pub := mem.New(), &trigram.MemPublisher{}
	j := job(store, pub, src, src)
	j.Diff = nil
	first := src.add(files)
	for gen, tree := range []string{first, first} {
		if out, err := j.Update(context.Background(), tree, int64(gen+1)); err != nil || !out.Published {
			t.Fatalf("move %d to the same tree: %v, published %v", gen, err, out.Published)
		}
	}
	for i := range 40 {
		files[fmt.Sprintf("big/f%04d.txt", i)] = fmt.Sprintf("kappa_1 new file %d with words\n", i)
	}
	big := src.add(files)
	out, err := j.Update(context.Background(), big, 3)
	st, _ := pub.Load(context.Background(), "main")
	if err != nil || !out.Base || len(st.Layers) != 1 {
		t.Errorf("a delta over half the base: %v, base %v, %d layers", err, out.Base, len(st.Layers))
	}
	agrees(t, &trigram.Index{Store: store, Pub: pub, Ref: "main"}, src, big, "after a base for a large move")
}

type countingScratch struct {
	mtsx.MemScratch
	n *atomic.Int32
}

func (c *countingScratch) Create(name string) (mtsx.ScratchFile, error) {
	c.n.Add(1)
	return c.MemScratch.Create(name)
}

func TestOneAttemptCreatesAtMostTheScratchFilesOfThreeWriters(t *testing.T) {
	t.Parallel()
	src := newSource()
	files := corpus(10)
	first := src.add(files)
	for i := range 60 {
		files[fmt.Sprintf("big/f%04d.txt", i)] = fmt.Sprintf("kappa_1 new file %d with words\n", i)
	}
	big := src.add(files)
	for _, fail := range []bool{false, true} {
		store := mem.New()
		pub := &crashing{MemPublisher: &trigram.MemPublisher{}}
		j := job(store, pub, src, src)
		j.Limits.MergeAt = 1
		if _, err := j.Update(context.Background(), first, 1); err != nil {
			t.Fatal(err)
		}
		var n atomic.Int32
		j.Build.Scratch = func() mtsx.Scratch { return &countingScratch{n: &n} }
		j.Build.RunLimit = 4 << 10
		if fail {
			pub.failSwap = func([]string) bool { return true }
		}
		out, err := j.Update(context.Background(), big, 2)
		if (err == nil) == fail || (!fail && !(out.Base && !out.Merged)) {
			t.Errorf("fail %v: %v, outcome %+v", fail, err, out)
		}
		if got, most := n.Load(), int32(3*(mtsx.MaxRuns+2)); got < 7 || got > most {
			t.Errorf("fail %v: the attempt created %d scratch files, want 7 to %d", fail, got, most)
		}
	}
}

func TestTwoRefsThatIndexOneTreeNameNoCommonLayer(t *testing.T) {
	t.Parallel()
	src := newSource()
	tree := src.add(corpus(50))
	store, pub := mem.New(), &trigram.MemPublisher{}
	keys := map[string]string{}
	for _, ref := range []string{"main", "dev"} {
		j := job(store, pub, src, src)
		j.Ref = ref
		if _, err := j.Update(context.Background(), tree, 1); err != nil {
			t.Fatal(err)
		}
		st, err := pub.Load(context.Background(), ref)
		if err != nil || len(st.Layers) == 0 {
			t.Fatalf("the state of %s: %+v %v", ref, st, err)
		}
		for _, l := range st.Layers {
			if other, ok := keys[l.Key]; ok {
				t.Errorf("refs %s and %s both name layer %s", other, ref, l.Key)
			}
			keys[l.Key] = ref
		}
	}
}

func TestAJobOnAClockBehindTheWallClockStillUploads(t *testing.T) {
	t.Parallel()
	src := newSource()
	tree := src.add(corpus(20))
	behind := func() time.Time { return time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC) }
	pub := &trigram.MemPublisher{Now: behind}
	j := job(ctxBucket{mem.New()}, pub, src, src)
	j.Now = behind
	if _, err := j.Update(context.Background(), tree, 1); err != nil {
		t.Fatalf("a job whose clock reads 2024: %v", err)
	}
	if st, _ := pub.Load(context.Background(), "main"); st.Tree != tree {
		t.Errorf("the state names %q, want %q", st.Tree, tree)
	}
}

type ctxBucket struct{ bucket.Store }

func (b ctxBucket) Create(ctx context.Context, key string, data []byte) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return b.Store.Create(ctx, key, data)
}

func (b ctxBucket) CreateFrom(ctx context.Context, key string, r io.Reader) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return b.Store.CreateFrom(ctx, key, r)
}

type countingStore struct {
	bucket.Store
	reads  atomic.Int64
	fail   atomic.Int64
	failAt atomic.Int64
	last   atomic.Int64
	spare  int
}

var errRead = errors.New("read failed")

func (c *countingStore) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if f, r := c.fail.Load(), c.reads.Add(1); (f > 0 && r >= f) || (off > 0 && off == c.failAt.Load()) {
		return nil, errRead
	}
	for l := c.last.Load(); off > l && !c.last.CompareAndSwap(l, off); l = c.last.Load() {
	}
	b, err := c.Store.GetRange(ctx, key, off, n)
	if err != nil || c.spare == 0 {
		return b, err
	}
	return append(make([]byte, 0, len(b)+c.spare), b...), nil
}

func TestTwoNamespacesThatNameOneKeyReadTheirOwnLayers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srcA, srcB := newSource(), newSource()
	other := corpus(50)
	for k, v := range other {
		other[k] = strings.ReplaceAll(v, "alpha", "gamma")
	}
	treeA, treeB := srcA.add(corpus(50)), srcB.add(other)
	storeA, storeB, pubA, pubB := mem.New(), mem.New(), &trigram.MemPublisher{}, &trigram.MemPublisher{}
	if _, err := job(storeA, pubA, srcA, srcA).Update(ctx, treeA, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := job(storeB, pubB, srcB, srcB).Update(ctx, treeB, 1); err != nil {
		t.Fatal(err)
	}
	stA, _ := pubA.Load(ctx, "main")
	stB, _ := pubB.Load(ctx, "main")
	data, err := storeB.Get(ctx, stB.Layers[0].Key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := storeB.Create(ctx, stA.Layers[0].Key, data); err != nil {
		t.Fatal(err)
	}
	stB.Layers[0].Key = stA.Layers[0].Key
	if err := pubB.Swap(ctx, "main", stB.Generation, stB, nil, time.Time{}); err != nil {
		t.Fatal(err)
	}
	shared := trigram.NewReaders(1<<20, 1<<20)
	agrees(t, &trigram.Index{Store: storeA, Pub: pubA, Ref: "main", Readers: shared.Within("a")}, srcA, treeA, "the first namespace")
	agrees(t, &trigram.Index{Store: storeB, Pub: pubB, Ref: "main", Readers: shared.Within("b")}, srcB, treeB, "the second namespace")
}

func TestAWarmReaderIsChargedAsAColdOne(t *testing.T) {
	t.Parallel()
	src := newSource()
	tree := src.add(corpus(50))
	store, pub := mem.New(), &trigram.MemPublisher{}
	if _, err := job(store, pub, src, src).Update(context.Background(), tree, 1); err != nil {
		t.Fatal(err)
	}
	q, _ := search.Compile(patterns[2])
	shared := trigram.NewReaders(1<<20, 0)
	var held [2]int64
	for i := range held {
		b := &budget{limit: 1 << 30}
		s, err := (&trigram.Index{Store: store, Pub: pub, Ref: "main", Readers: shared, Charge: b.charge}).Candidates(context.Background(), tree, q)
		if err != nil {
			t.Fatal(err)
		}
		held[i] = b.held
		s.Close()
	}
	if held[1] != held[0] {
		t.Errorf("charge of a query with a cold and a warm reader: %v, want equal", held)
	}
}

func TestCandidatesInManyBlocksAgreeAndAFailedReadAheadFailsTheQuery(t *testing.T) {
	t.Parallel()
	src := newSource()
	n := 20 * mtsx.BlockEntries
	tree := src.add(corpus(n))
	store, pub := &countingStore{Store: mem.New()}, &trigram.MemPublisher{}
	if _, err := job(store, pub, src, src).Update(context.Background(), tree, 1); err != nil {
		t.Fatal(err)
	}
	idx := &trigram.Index{Store: store, Pub: pub, Ref: "main", Readers: trigram.NewReaders(1<<20, 0)}
	agrees(t, idx, src, tree, "candidates in many blocks")
	lastFile := search.Request{Pattern: fmt.Sprintf("alpha %d beta", n-1-(n-1)%7+6-7), Limit: search.MaxLimit}
	store.last.Store(0)
	before := store.reads.Load()
	if res, err := answer(idx, src, tree, lastFile); err != nil || len(res.Files) != 1 {
		t.Fatalf("the last file: %v", err)
	}
	reads := store.reads.Load() - before
	store.reads.Store(0)
	store.fail.Store(reads - 2)
	if _, err := answer(idx, src, tree, lastFile); !errors.Is(err, errRead) {
		t.Errorf("a failed read of a block ahead: %v, want the read error", err)
	}
	store.fail.Store(0)
	store.failAt.Store(store.last.Load())
	q, _ := search.Compile(patterns[2])
	stream, err := idx.Candidates(context.Background(), tree, q)
	if err != nil {
		t.Fatal(err)
	}
	if c, err := stream.Next(context.Background()); err != nil || len(c) == 0 {
		t.Errorf("a window that ends before a block that fails: %d candidates, %v", len(c), err)
	}
	stream.Close()
	if _, err := answer(idx, src, tree, lastFile); !errors.Is(err, errRead) {
		t.Errorf("a query that reaches a block that fails: %v, want the read error", err)
	}
}

func TestAQueryWithWarmCachesReadsNoLayerAgain(t *testing.T) {
	t.Parallel()
	src := newSource()
	tree := src.add(corpus(50))
	store, pub := &countingStore{Store: mem.New()}, &trigram.MemPublisher{}
	if _, err := job(store, pub, src, src).Update(context.Background(), tree, 1); err != nil {
		t.Fatal(err)
	}
	idx := &trigram.Index{Store: store, Pub: pub, Ref: "main", Readers: trigram.NewReaders(1<<20, 0)}
	var reads [2]int64
	for i := range reads {
		before := store.reads.Load()
		if _, err := answer(idx, src, tree, patterns[2]); err != nil {
			t.Fatal(err)
		}
		reads[i] = store.reads.Load() - before
	}
	if reads[1] != reads[0]-2 {
		t.Errorf("reads of a query with a cold and a warm reader cache: %v, want the second without the footer and the metadata", reads)
	}
	agrees(t, idx, src, tree, "with a warm reader cache")
	idx.Readers = trigram.NewReaders(1<<20, 1<<20)
	for i := range reads {
		before := store.reads.Load()
		if _, err := answer(idx, src, tree, patterns[2]); err != nil {
			t.Fatal(err)
		}
		reads[i] = store.reads.Load() - before
	}
	if reads[0] == 0 || reads[1] != 0 {
		t.Errorf("reads of a query with a cold and a warm range cache: %v, want none the second time", reads)
	}
}

func removeFrom(store bucket.Store) func(context.Context, string) (bool, error) {
	return func(ctx context.Context, key string) (bool, error) {
		v, err := store.Version(ctx, key)
		if errors.Is(err, bucket.ErrNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return true, store.Delete(ctx, key, v)
	}
}

func TestAQueryAfterAPathReadsOnlyTheBlocksPastIt(t *testing.T) {
	t.Parallel()
	src := newSource()
	files := corpus(20 * mtsx.BlockEntries)
	tree := src.add(files)
	store, pub := &countingStore{Store: mem.New()}, &trigram.MemPublisher{}
	if _, err := job(store, pub, src, src).Update(context.Background(), tree, 1); err != nil {
		t.Fatal(err)
	}
	idx := &trigram.Index{Store: store, Pub: pub, Ref: "main", Readers: trigram.NewReaders(1<<20, 0)}
	paths := slices.Sorted(maps.Keys(files))
	req := search.Request{Pattern: "a", Limit: search.MaxLimit, After: paths[len(paths)-10]}
	want, _ := answer(scan.New(src), src, tree, req)
	answer(idx, src, tree, search.Request{Pattern: "no_such_word"})
	store.reads.Store(0)
	got, err := answer(idx, src, tree, req)
	if err != nil || !reflect.DeepEqual(got, want) || len(got.Files) == 0 {
		t.Fatalf("after %q: %v\n got  %+v\n want %+v", req.After, err, got, want)
	}
	if n := store.reads.Load(); n > 2 {
		t.Errorf("after %q the query read %d ranges, want at most 2 of 20 blocks", req.After, n)
	}
}
