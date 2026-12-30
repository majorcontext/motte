package store_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/internal/treeindex"
)

type dirNode map[string]any

func putDir(objs *[]gitpack.Object, d dirNode) gitpack.SHA {
	var es []treeindex.Entry
	for name, v := range d {
		switch x := v.(type) {
		case string:
			o := gitpack.Object{Type: gitpack.Blob, Data: []byte(x)}
			*objs = append(*objs, o)
			es = append(es, treeindex.Entry{Name: name, Mode: 0o100644, ID: gitpack.Hash(o.Type, o.Data)})
		case dirNode:
			es = append(es, treeindex.Entry{Name: name, Mode: 0o40000, ID: putDir(objs, x)})
		}
	}
	data := treeindex.TreeBytes(es)
	*objs = append(*objs, gitpack.Object{Type: gitpack.Tree, Data: data})
	return gitpack.Hash(gitpack.Tree, data)
}

func (d dirNode) clone() dirNode {
	out := dirNode{}
	for k, v := range d {
		if sub, ok := v.(dirNode); ok {
			v = sub.clone()
		}
		out[k] = v
	}
	return out
}

func randomDir(n *dirNode, r *rand.Rand) dirNode {
	d := *n
	for {
		var subs []string
		for k, v := range d {
			if _, ok := v.(dirNode); ok {
				subs = append(subs, k)
			}
		}
		if len(subs) == 0 || r.IntN(3) == 0 {
			return d
		}
		d = d[subs[r.IntN(len(subs))]].(dirNode)
	}
}

func treeHistory(t *testing.T, w *world, r *rand.Rand, steps int) []gitpack.SHA {
	t.Helper()
	return treeHistorySized(t, w, r, steps, 4, 5, 6)
}

func treeHistorySized(t *testing.T, w *world, r *rand.Rand, steps, dirs, subs, files int) []gitpack.SHA {
	t.Helper()
	base := dirNode{}
	for i := range dirs {
		sub := dirNode{}
		for j := range subs {
			leaf := dirNode{}
			for k := range files {
				leaf[fmt.Sprintf("f%d.js", k)] = strings.Repeat("x", 10+i+j+k)
			}
			sub[fmt.Sprintf("p%d", j)] = leaf
		}
		base[fmt.Sprintf("d%d", i)] = sub
	}
	var commits []gitpack.SHA
	cur := base
	for step := range steps {
		cur = cur.clone()
		for range 1 + r.IntN(3) {
			d := randomDir(&cur, r)
			switch r.IntN(4) {
			case 0:
				d[fmt.Sprintf("new%d.txt", r.IntN(1000))] = strings.Repeat("n", r.IntN(300))
			case 1:
				d[fmt.Sprintf("nd%d", r.IntN(5))] = dirNode{"inner": strings.Repeat("i", r.IntN(50))}
			case 2:
				for k := range d {
					delete(d, k)
					break
				}
			default:
				for k, v := range d {
					if _, ok := v.(string); ok {
						d[k] = strings.Repeat("m", r.IntN(500)) + fmt.Sprint(step)
						break
					}
				}
			}
		}
		var objs []gitpack.Object
		tree := putDir(&objs, cur)
		body := fmt.Sprintf("tree %s\n", tree)
		if len(commits) > 0 {
			body += fmt.Sprintf("parent %s\n", commits[len(commits)-1])
		}
		body += fmt.Sprintf("author a <a@x> %d +0000\ncommitter a <a@x> %d +0000\n\nstep %d\n", 1700000000+step, 1700000000+step, step)
		c := gitpack.Object{Type: gitpack.Commit, Data: []byte(body)}
		objs = append(objs, c)
		if _, err := w.svc.PutObjects(t.Context(), repo, objs); err != nil {
			t.Fatal(err)
		}
		commits = append(commits, gitpack.Hash(c.Type, c.Data))
	}
	return commits
}

func commitTree(t *testing.T, w *world, commit gitpack.SHA) gitpack.SHA {
	t.Helper()
	info, err := w.svc.Commit(t.Context(), repo, commit, nil)
	if err != nil {
		t.Fatal(err)
	}
	return info.Tree
}

func TestADerivedTreeIndexEqualsTheIndexBuiltFromAllTheTrees(t *testing.T) {
	t.Parallel()
	for seed := range uint64(4) {
		w := newWorld(t)
		commits := treeHistory(t, w, rand.New(rand.NewPCG(seed, 5)), 12)
		for i, c := range commits {
			if i > 0 && commitTree(t, w, commits[i-1]) != commitTree(t, w, c) {
				prev := commitTree(t, w, commits[i-1])
				b, err := store.TreeIndexBytes(w.svc, repo, commits[i-1], false)
				if err != nil {
					t.Fatal(err)
				}
				if !w.svc.KeepTreeIndexForTest(repo, prev, b) {
					t.Fatal("the index of the parent was not kept")
				}
				derived, err := store.TreeIndexBytes(w.svc, repo, c, true)
				if err != nil || derived == nil {
					t.Fatalf("seed %d step %d: derive = %d bytes, %v", seed, i, len(derived), err)
				}
				full, err := store.TreeIndexBytes(w.svc, repo, c, false)
				if err != nil || !bytes.Equal(derived, full) {
					t.Fatalf("seed %d step %d: the derived index differs from the full one (%v)", seed, i, err)
				}
			}
		}
	}
}

type indexReads struct {
	bucket.Store
	big atomic.Int64
}

func (b *indexReads) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.Contains(key, "/trees/") && n >= 1<<20 {
		b.big.Add(1)
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func TestTheMoveOfARefKeepsTheTreeIndexAndAFreshReaderReadsOneObject(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	commits := treeHistory(t, w, rand.New(rand.NewPCG(1, 2)), 4)
	reads := &indexReads{Store: w.spy}
	svc := newService(w, reads)
	for i, c := range commits {
		svc.KeepWalk(repo, "main", int64(i+1), c)
		svc.WaitKept()
	}
	if got := reads.big.Load(); got != int64(len(commits)-1) {
		t.Fatalf("the precompute read %d kept indexes, want one of the parent for each move after the first", got)
	}
	reader := newService(w, w.spy)
	tree := commitTree(t, w, commits[3])
	before := w.spy.reads.Load()
	b, err := reader.TreeIndex(t.Context(), repo, tree, func(int64) error { return nil }, nil)
	if err != nil || w.spy.reads.Load()-before != 1 {
		t.Fatalf("a fresh read of the index made %d bucket reads, %v, want 1", w.spy.reads.Load()-before, err)
	}
	ix, err := treeindex.Open(b)
	if err == nil {
		_, err = ix.Trees(tree, nil)
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reader.TreeIndex(t.Context(), repo, gitpack.Hash(gitpack.Tree, []byte("absent")), func(int64) error { return nil }, nil); err == nil {
		t.Fatal("an index of a missing tree was returned")
	}
}

func TestTreeIndexesBuiltOnRequestStayAtTheRetentionBound(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	commits := treeHistorySized(t, w, rand.New(rand.NewPCG(4, 4)), 3*store.WalkRetention/2, 1, 2, 2)
	svc := newService(w, w.spy)
	count := func() int {
		names, err := w.mem.List(t.Context(), "repos/native/", "", 10000)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, k := range names {
			if strings.Contains(k, "/trees/") {
				n++
			}
		}
		return n
	}
	for _, c := range commits {
		if _, err := svc.TreeIndex(t.Context(), repo, commitTree(t, w, c), func(int64) error { return nil }, nil); err != nil {
			t.Fatal(err)
		}
		svc.WaitKept()
		if got := count(); got > store.WalkRetention {
			t.Fatalf("%d indexes kept, want at most %d", got, store.WalkRetention)
		}
	}
}

func TestATreeWithVeryLongNamesGetsNoIndexAndTheMemoryStaysBounded(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte("x")}
	objs := []gitpack.Object{blob}
	var top []treeindex.Entry
	for i := range 5 {
		var es []treeindex.Entry
		for j := range 300 {
			es = append(es, treeindex.Entry{Name: fmt.Sprintf("%0230d", j) + fmt.Sprint(i), Mode: 0o100644, ID: gitpack.Hash(blob.Type, blob.Data)})
		}
		data := treeindex.TreeBytes(es)
		objs = append(objs, gitpack.Object{Type: gitpack.Tree, Data: data})
		top = append(top, treeindex.Entry{Name: fmt.Sprint("d", i), Mode: 0o40000, ID: gitpack.Hash(gitpack.Tree, data)})
	}
	data := treeindex.TreeBytes(top)
	objs = append(objs, gitpack.Object{Type: gitpack.Tree, Data: data})
	tree := gitpack.Hash(gitpack.Tree, data)
	if _, err := w.svc.PutObjects(t.Context(), repo, objs); err != nil {
		t.Fatal(err)
	}
	low := newService(w, w.spy)
	store.SetMaxTreeBytes(low, 256<<10)
	if _, err := low.TreeIndex(t.Context(), repo, tree, func(int64) error { return nil }, nil); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("an index of 400 KB of tree objects under a bound of 256 KiB: %v, want ErrNotFound", err)
	}
	if _, err := w.svc.TreeIndex(t.Context(), repo, tree, func(int64) error { return nil }, nil); err != nil {
		t.Fatalf("the index of the same trees under the default bound: %v", err)
	}
}

func TestABuildChargesItsRequestAndStartsWhileOthersWaitForMemory(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	commits := treeHistory(t, w, rand.New(rand.NewPCG(6, 6)), 3)
	held, err := w.svc.Reserve(t.Context(), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	waited := make(chan struct{})
	go func() {
		defer close(waited)
		if release, err := w.svc.Reserve(t.Context(), store.MemoryBudget); err == nil {
			release()
		}
	}()
	for {
		release, ok := w.svc.TryReserve(1)
		if !ok {
			break
		}
		release()
		runtime.Gosched()
	}
	if _, err := w.svc.TreeIndex(t.Context(), repo, commitTree(t, w, commits[1]), func(int64) error { return nil }, nil); err != nil {
		t.Fatalf("a build whose request holds its memory, behind a request that waits: %v", err)
	}
	var mine func()
	fair := func(n int64) error {
		if mine != nil {
			mine()
		}
		var err error
		mine, err = w.svc.Reserve(t.Context(), n)
		return err
	}
	built := make(chan error, 1)
	go func() {
		_, err := w.svc.TreeIndex(t.Context(), repo, commitTree(t, w, commits[2]), fair, nil)
		built <- err
	}()
	held()
	if err := <-built; err != nil {
		t.Fatalf("a build that waits for memory while it holds nothing: %v", err)
	}
	mine()
	<-waited
}

func TestADerivationChargesTheExpandedNamesBeforeItDecodesThem(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	long := strings.Repeat("p", 60000)
	var es []treeindex.Entry
	for i := range 256 {
		es = append(es, treeindex.Entry{Name: fmt.Sprintf("%s%04d", long, i), Mode: 0o100644, ID: gitpack.Hash(gitpack.Blob, []byte{byte(i)})})
	}
	data := treeindex.TreeBytes(es)
	parentTree := gitpack.Hash(gitpack.Tree, data)
	obj, err := treeindex.Encode(parentTree, []treeindex.Tree{{ID: parentTree, Entries: es}}, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	if !w.svc.KeepTreeIndexForTest(repo, parentTree, obj) {
		t.Fatal("the parent index was not kept")
	}
	commit := func(tree gitpack.SHA, parent string) gitpack.Object {
		body := fmt.Sprintf("tree %s\n%sauthor a <a@x> 1 +0000\ncommitter a <a@x> 1 +0000\n\nc\n", tree, parent)
		return gitpack.Object{Type: gitpack.Commit, Data: []byte(body)}
	}
	p := commit(parentTree, "")
	c := commit(gitpack.Hash(gitpack.Tree, []byte("another")), "parent "+gitpack.Hash(gitpack.Commit, p.Data).String()+"\n")
	if _, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{p, c}); err != nil {
		t.Fatal(err)
	}
	var asked int64
	_, err = store.DeriveForTest(w.svc, repo, gitpack.Hash(gitpack.Commit, c.Data), func(n int64) error {
		asked = max(asked, n)
		if n > 64<<20 {
			return errors.New("the budget is spent")
		}
		return nil
	})
	if err == nil || asked < 8*15_000_000 {
		t.Fatalf("derive = %v after it reserved %d bytes, want a refusal that follows a reservation for the expanded names", err, asked)
	}
}

type request struct {
	svc   *store.Service
	extra int64
	held  int64
	rel   func()
	wait  func()
	calls int
}

func (r *request) hold(t *testing.T, n int64) {
	t.Helper()
	rel, err := r.svc.Reserve(t.Context(), n)
	if err != nil {
		t.Fatal(err)
	}
	r.rel, r.held = rel, n
}

func (r *request) ensure(n int64) error {
	r.calls++
	if r.wait != nil {
		r.wait()
	}
	n += r.extra
	if n <= r.held {
		return nil
	}
	r.idle()
	rel, err := r.svc.Reserve(context.Background(), n)
	if err != nil {
		return err
	}
	r.rel, r.held = rel, n
	return nil
}

func (r *request) idle() {
	if r.rel != nil {
		r.rel()
	}
	r.rel, r.held = nil, 0
}

func coldTree(t *testing.T, w *world, n int) gitpack.SHA {
	t.Helper()
	var objs []gitpack.Object
	tree := putDir(&objs, dirNode{"d": dirNode{"f": fmt.Sprintf("tree %d", n)}, "g": strings.Repeat("g", n)})
	if _, err := w.svc.PutObjects(t.Context(), repo, objs); err != nil {
		t.Fatal(err)
	}
	return tree
}

func TestRequestsThatWaitForABuildHoldNoMemoryTheBuildNeeds(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	same, a, b, c := coldTree(t, w, 1), coldTree(t, w, 2), coldTree(t, w, 3), coldTree(t, w, 4)
	reqs := make([]*request, 120)
	for i := range reqs {
		reqs[i] = &request{svc: w.svc, extra: 64 << 20}
		reqs[i].hold(t, 4<<20)
	}
	errs := make(chan error, len(reqs))
	for _, r := range reqs {
		go func() { _, err := w.svc.TreeIndex(t.Context(), repo, same, r.ensure, r.idle); r.idle(); errs <- err }()
	}
	for range reqs {
		if err := <-errs; err != nil {
			t.Fatalf("one of 120 requests for one tree: %v", err)
		}
	}
	building := make(chan struct{}, 2)
	gate := make(chan struct{})
	slots := []*request{{svc: w.svc, extra: 250 << 20}, {svc: w.svc, extra: 250 << 20}}
	for i, r := range slots {
		r.wait = func() {
			if r.calls == 1 {
				building <- struct{}{}
				<-gate
			}
		}
		go func() {
			_, err := w.svc.TreeIndex(t.Context(), repo, []gitpack.SHA{a, b}[i], r.ensure, r.idle)
			r.idle()
			errs <- err
		}()
	}
	<-building
	<-building
	waiter := &request{svc: w.svc}
	waiter.hold(t, 300<<20)
	go func() {
		_, err := w.svc.TreeIndex(t.Context(), repo, c, waiter.ensure, waiter.idle)
		waiter.idle()
		errs <- err
	}()
	close(gate)
	for range 3 {
		if err := <-errs; err != nil {
			t.Fatalf("two builds and a request that waits for a build slot: %v", err)
		}
	}
}

func TestABuildThatWaitsForMemoryHoldsNoBuildSlot(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	trees := []gitpack.SHA{coldTree(t, w, 6), coldTree(t, w, 7)}
	waiting, gate, errs := make(chan struct{}), make(chan struct{}), make(chan error, len(trees))
	for _, tree := range trees {
		r := &request{svc: w.svc}
		r.wait = func() {
			if r.calls == 1 {
				waiting <- struct{}{}
				<-gate
			}
		}
		go func() { _, err := w.svc.TreeIndex(t.Context(), repo, tree, r.ensure, r.idle); r.idle(); errs <- err }()
	}
	<-waiting
	<-waiting
	var objs []gitpack.Object
	wide := dirNode{}
	for i := range 8 {
		d := dirNode{}
		for j := range 300 {
			d[fmt.Sprintf("%0250d", j)] = fmt.Sprint(i)
		}
		wide[fmt.Sprint(i)] = d
	}
	tree := putDir(&objs, wide)
	if _, err := w.svc.PutObjects(t.Context(), repo, objs); err != nil {
		t.Fatal(err)
	}
	other, most := &request{svc: w.svc}, int64(0)
	other.wait = func() { most = max(most, other.held) }
	if _, err := w.svc.TreeIndex(t.Context(), repo, tree, other.ensure, other.idle); err != nil || most != 8<<20 {
		t.Errorf("a build of 650 KB of trees beside two builds that wait for memory: %v with a hold of %d, want 8 MiB", err, most)
	}
	other.idle()
	close(gate)
	for range trees {
		if err := <-errs; err != nil {
			t.Errorf("a build that waited for memory: %v", err)
		}
	}
}

func TestTheRequestThatRunsASharedBuildReturnsItsOwnFailure(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tree := coldTree(t, w, 5)
	errMore := errors.New("more memory")
	building, joined := make(chan struct{}), make(chan struct{})
	leaderCalls := 0
	leader := func(int64) error {
		leaderCalls++
		if leaderCalls == 1 {
			close(building)
			<-joined
			for range 10000 {
				runtime.Gosched()
			}
			return errMore
		}
		return nil
	}
	got := make(chan error, 1)
	go func() { _, err := w.svc.TreeIndex(t.Context(), repo, tree, leader, nil); got <- err }()
	<-building
	follower := &request{svc: w.svc}
	var once sync.Once
	if _, err := w.svc.TreeIndex(t.Context(), repo, tree, follower.ensure, func() {
		once.Do(func() { close(joined) })
		follower.idle()
	}); err != nil {
		t.Errorf("the request that shared the failed build: %v", err)
	}
	follower.idle()
	if err := <-got; !errors.Is(err, errMore) || leaderCalls != 1 {
		t.Errorf("the request that ran the build: %v after %d calls of its ensure, want its own failure after 1", err, leaderCalls)
	}
}
