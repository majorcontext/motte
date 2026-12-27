package layoutplan_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/bucket/mem"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layoutplan"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta/sqlite"
)

var repo = store.Repo{Prefix: "native", Path: "secretname"}

// counted counts the reads of packs.
type counted struct {
	bucket.Store
	reads, bytes atomic.Int64
}

func (c *counted) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.HasSuffix(key, ".pack") {
		c.reads.Add(1)
	}
	d, err := c.Store.GetRange(ctx, key, off, n)
	c.bytes.Add(int64(len(d)))
	return d, err
}

type world struct {
	t     *testing.T
	meta  *sqlite.Store
	st    *counted
	svc   *store.Service
	noise *rand.ChaCha8
}

func newWorld(t *testing.T) *world {
	m, err := sqlite.Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	w := &world{t: t, meta: m, st: &counted{Store: mem.New()}, noise: rand.NewChaCha8([32]byte{})}
	w.svc = store.New(w.st, m)
	return w
}

func (w *world) config(commit gitpack.SHA) layoutplan.Config {
	row, err := w.meta.Manifest(w.t.Context(), repo.String())
	if err != nil {
		w.t.Fatal(err)
	}
	return layoutplan.Config{Bucket: w.st, Repo: repo, Manifest: row.Body, Commit: commit, MaxReads: 1000, MaxBytes: 64 << 20}
}

func (w *world) put(objs ...gitpack.Object) {
	if _, err := w.svc.PutObjects(w.t.Context(), repo, objs); err != nil {
		w.t.Fatal(err)
	}
	w.svc.WaitKept()
}

// commit stores each file in a pack beside a large object, and then the tree and the commit in a pack of their own.
func (w *world) commit(hour int, parent gitpack.SHA, files [][]byte, from int) gitpack.SHA {
	var blobs []gitpack.Object
	var tree []byte
	for i, d := range files {
		if i >= from {
			gap := make([]byte, 90<<10)
			_, _ = w.noise.Read(gap)
			blobs = append(blobs, gitpack.Object{Type: gitpack.Blob, Data: d}, gitpack.Object{Type: gitpack.Blob, Data: gap})
		}
		sha := gitpack.Hash(gitpack.Blob, d)
		tree = append(fmt.Appendf(tree, "100644 secretfile%04d\x00", i), sha[:]...)
	}
	w.put(blobs...)
	top := gitpack.Hash(gitpack.Tree, tree)
	c := fmt.Appendf(nil, "tree %s\n", top)
	if parent != (gitpack.SHA{}) {
		c = fmt.Appendf(c, "parent %s\n", parent)
	}
	at := 1_700_000_000 + hour*3600
	c = fmt.Appendf(c, "author a <a> %d +0000\ncommitter a <a> %d +0000\n\nm\n", at, at)
	w.put(gitpack.Object{Type: gitpack.Tree, Data: tree}, gitpack.Object{Type: gitpack.Commit, Data: c})
	return gitpack.Hash(gitpack.Commit, c)
}

// TestPlanCountsTheReadsOfARealStream: the plan is of use only when its count for the packs of today is the count that
// a stream of the same files makes, and it may show no name.
func TestPlanCountsTheReadsOfARealStream(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	m := w.meta
	files := make([][]byte, 300)
	for i := range files {
		files[i] = fmt.Appendf(nil, "file %d", i)
	}
	first := w.commit(0, gitpack.SHA{}, files, 0)
	for i := range 6 {
		files[294+i] = fmt.Appendf(nil, "second %d", i)
	}
	second := w.commit(240, first, files, 294)
	for i := range 30 {
		files[270+i] = fmt.Appendf(nil, "third %d", i)
	}
	third := w.commit(480, second, files, 270)

	c := w.config(third)
	w.st.reads.Store(0)
	r, err := layoutplan.Run(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}

	var shas []gitpack.SHA
	for _, d := range files {
		shas = append(shas, gitpack.Hash(gitpack.Blob, d))
	}
	w.st.reads.Store(0)
	cold := store.New(w.st, m)
	if err := cold.BlobsEach(t.Context(), repo, shas, nil, func(gitpack.SHA, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if got := w.st.reads.Load(); r.Today.All() != got {
		t.Errorf("the plan counts %d reads today, a stream makes %d", r.Today.All(), got)
	}
	if n := r.Fresh.All(); n == 0 || n > 4 {
		t.Errorf("a fresh tree pack takes %d reads, want one or two for the first file and for each of the 2 windows", n)
	}
	if r.SmallFiles != 300 || r.Commits != 3 || r.Rebuilds != 1 || r.Worst == nil || r.Worst.Missing != 30 || r.Worst.Hours != 240 || r.Worst.Reads.All() <= r.Fresh.All() {
		t.Errorf("report = %+v, worst = %+v", r, r.Worst)
	}
	var out bytes.Buffer
	if err := r.Write(&out); err != nil || strings.Contains(out.String(), "secret") {
		t.Errorf("report = %q, %v", out.String(), err)
	}

	c.MaxReads = 5
	if _, err := layoutplan.Run(t.Context(), c); !errors.Is(err, layoutplan.ErrReads) || strings.Contains(err.Error(), "secret") {
		t.Errorf("a plan over its reads = %v, want ErrReads", err)
	}
	c.MaxReads, c.MaxBytes = 1000, 20<<10
	w.st.bytes.Store(0)
	if _, err := layoutplan.Run(t.Context(), c); !errors.Is(err, layoutplan.ErrBytes) || w.st.bytes.Load() > c.MaxBytes {
		t.Errorf("a plan over its bytes = %v after %d bytes, want ErrBytes within %d", err, w.st.bytes.Load(), c.MaxBytes)
	}
	c.MaxBytes, c.Bucket = 64<<20, mem.New()
	if _, err := layoutplan.Run(t.Context(), c); err == nil || strings.Contains(err.Error(), "repos/") {
		t.Errorf("a plan of a bucket without the packs = %v, want an error without a key", err)
	}
}

// TestTheHistoryFollowsTheParents: a rule that looks at each of two close samples would build too often, and a commit
// with a wrong date must not hide the commits before it.
func TestTheHistoryFollowsTheParents(t *testing.T) {
	t.Parallel()
	const day = 24
	for _, c := range []struct{ hours, want []int }{
		{[]int{0, 5, 10, 17, 24}, []int{5, 5, 3, 24, 0}},
		{[]int{39 * day, 0, 40 * day}, []int{3, 2, 1, day, 1}},
		{[]int{39 * day, 11 * day, 40 * day}, []int{3, 2, 1, day, 1}},
		{[]int{39 * day, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 40 * day}, []int{18, 2, 1, day, 16}},
		{[]int{0, 39 * day, 90 * day, 40 * day}, []int{3, 2, 1, day, 1}},
	} {
		w := newWorld(t)
		var last gitpack.SHA
		for _, hour := range c.hours {
			last = w.commit(hour, last, [][]byte{fmt.Appendf(nil, "file of %d", hour)}, 0)
		}
		r, err := layoutplan.Run(t.Context(), w.config(last))
		if got := []int{r.Commits, r.Samples, r.Rebuilds, r.HistoryHours, r.DatesMoved}; err != nil || !slices.Equal(got, c.want) {
			t.Errorf("hours %v: commits, samples, rebuilds, hours and moved dates = %v, %v, want %v", c.hours, got, err, c.want)
		}
	}
}

// TestATreePackOfNoFilesSavesNothing: a stream reads each file from the packs of today when the older commit had only large files.
func TestATreePackOfNoFilesSavesNothing(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	first := w.commit(0, gitpack.SHA{}, [][]byte{make([]byte, 65<<10)}, 0)
	r, err := layoutplan.Run(t.Context(), w.config(w.commit(24, first, [][]byte{[]byte("one")}, 0)))
	if err != nil || r.Worst == nil || r.Today.All() == 0 || r.Worst.Reads.All() != r.Today.All() {
		t.Errorf("report = %+v, worst = %+v, %v, want the reads of today for the empty pack", r, r.Worst, err)
	}
}
