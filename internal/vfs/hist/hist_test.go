package hist

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
)

type chain struct {
	window []gitpack.SHA
	pack   []byte
	objs   map[gitpack.SHA][]byte
}

func makeChain(tag string, n int) chain {
	c := chain{objs: map[gitpack.SHA][]byte{}}
	var objs []gitpack.Object
	add := func(t gitpack.Type, data []byte) gitpack.SHA {
		objs = append(objs, gitpack.Object{Type: t, Data: data})
		s := gitpack.Hash(t, data)
		c.objs[s] = data
		return s
	}
	parent := ""
	for i := range n {
		blob := add(gitpack.Blob, []byte(fmt.Sprintf("%s file %d", tag, i)))
		tree := add(gitpack.Tree, append([]byte("100644 f\x00"), blob[:]...))
		body := "tree " + tree.String() + "\n" + parent + "\nmsg " + tag + fmt.Sprint(i) + "\n"
		commit := add(gitpack.Commit, []byte(body))
		parent = "parent " + commit.String() + "\n"
		c.window = append([]gitpack.SHA{commit}, c.window...)
	}
	c.pack, _, _ = gitpack.Build(objs)
	return c
}

func open(t *testing.T, cap int64) *Dir {
	t.Helper()
	d, err := Open(t.TempDir(), cap)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func publish(t *testing.T, d *Dir, c chain) {
	t.Helper()
	if _, err := d.Publish(context.Background(), c.window, [][]byte{c.pack}); err != nil {
		t.Fatal(err)
	}
}

func dirBytes(t *testing.T, path string) (n int64, names []string) {
	t.Helper()
	es, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range es {
		if fi, err := e.Info(); err == nil && !e.IsDir() {
			n += fi.Size()
			names = append(names, e.Name())
		}
	}
	return n, names
}

func TestPublishedObjectsReadBackAndTheWalkListsTheCommitsNewestFirst(t *testing.T) {
	t.Parallel()
	d, c := open(t, 1<<20), makeChain("a", 5)
	publish(t, d, c)
	for s, want := range c.objs {
		if _, got, ok := d.Object(s); !ok || string(got) != string(want) {
			t.Fatalf("Object(%s) = %q, %v", s, got, ok)
		}
	}
	if _, _, ok := d.Object(gitpack.Hash(gitpack.Blob, []byte("elsewhere"))); ok {
		t.Error("an object that no pack holds was found")
	}
	got, ok := d.Walk(c.window[0], 100)
	if !ok || len(got) != 5 || gitpack.Hash(gitpack.Commit, got[0].Data) != c.window[0] || gitpack.Hash(gitpack.Commit, got[4].Data) != c.window[4] {
		t.Errorf("Walk = %d commits, %v", len(got), ok)
	}
	if got, ok := d.Walk(c.window[0], 2); !ok || len(got) != 2 {
		t.Errorf("Walk with limit 2 = %d commits, %v", len(got), ok)
	}
	if _, ok := d.Walk(gitpack.Hash(gitpack.Commit, []byte("tree x\n")), 10); ok {
		t.Error("a walk from a commit that no pack holds answered")
	}
}

func TestAWalkThatReachesACommitOutsideTheRangeFallsBack(t *testing.T) {
	t.Parallel()
	d, c := open(t, 1<<20), makeChain("a", 5)
	if _, err := d.Publish(context.Background(), c.window[:3], [][]byte{makeChainPrefix(c, 3)}); err != nil {
		t.Fatal(err)
	}
	if _, ok := d.Walk(c.window[0], 100); ok {
		t.Error("a walk with a parent that the range lacks answered with part of the history")
	}
}

func makeChainPrefix(c chain, n int) []byte {
	var objs []gitpack.Object
	for _, s := range c.window[:n] {
		objs = append(objs, gitpack.Object{Type: gitpack.Commit, Data: c.objs[s]})
	}
	p, _, _ := gitpack.Build(objs)
	return p
}

func TestReopenKeepsTheRangesThatMatchAndDropsADamagedOne(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	d, err := Open(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	a, b := makeChain("a", 3), makeChain("b", 3)
	publish(t, d, a)
	publish(t, d, b)
	if err := os.WriteFile(filepath.Join(path, "r-1-0.idx"), []byte("damaged"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "r-9-0.pack"), []byte("stray"), 0o600); err != nil {
		t.Fatal(err)
	}
	d2, err := Open(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok := d2.Object(a.window[0]); !ok {
		t.Error("the intact range is gone after the reopen")
	}
	if _, _, ok := d2.Object(b.window[0]); ok {
		t.Error("the damaged range still answers")
	}
	if n := d2.Stats.BadPacks.Load(); n != 1 {
		t.Errorf("bad packs = %d, want 1", n)
	}
	if _, names := dirBytes(t, path); len(names) != 3 {
		t.Errorf("the directory holds %v, want the catalog, one pack and one index", names)
	}
}

func TestAnObjectThatFailsItsHashDropsItsRangeAndIsAMiss(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	d, err := Open(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	c := makeChain("a", 4)
	publish(t, d, c)
	f, err := os.OpenFile(filepath.Join(path, "r-0-0.pack"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0xff, 0xff, 0xff, 0xff}, 40); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	for s := range c.objs {
		d.Object(s)
	}
	if d.Stats.BadObjects.Load() == 0 {
		t.Error("a damaged pack gave no bad object")
	}
	if _, ok := d.Walk(c.window[0], 10); ok {
		t.Error("the range of a damaged pack still answers")
	}
	if n, _ := dirBytes(t, path); n > 200 {
		t.Errorf("the directory still holds %d bytes of the dropped range", n)
	}
}

func TestTheBudgetEvictsTheRangeThatWasReadLeastRecentlyAndRefusesARangeThatNeverFits(t *testing.T) {
	t.Parallel()
	a, b, c := makeChain("a", 6), makeChain("b", 6), makeChain("c", 6)
	one := int64(len(a.pack)) * 2
	path := t.TempDir()
	d, err := Open(path, 2*one+one/2)
	if err != nil {
		t.Fatal(err)
	}
	publish(t, d, a)
	publish(t, d, b)
	if _, _, ok := d.Object(a.window[0]); !ok {
		t.Fatal("range a is gone")
	}
	publish(t, d, c)
	if _, _, ok := d.Object(b.window[0]); ok {
		t.Error("range b survived although it was read least recently")
	}
	for _, r := range []chain{a, c} {
		if _, _, ok := d.Object(r.window[0]); !ok {
			t.Error("a range that was read or just published is gone")
		}
	}
	n, _ := dirBytes(t, path)
	cat, _ := os.Stat(filepath.Join(path, catalogName))
	if n -= cat.Size(); n != d.Bytes() || n > d.cap {
		t.Errorf("the packs hold %d bytes and the directory counts %d, budget %d", n, d.Bytes(), d.cap)
	}
	if d.Stats.Evictions.Load() != 1 {
		t.Errorf("evictions = %d, want 1", d.Stats.Evictions.Load())
	}
	before := d.Bytes()
	huge := makeChain("huge", 200)
	if _, err := d.Publish(context.Background(), huge.window, [][]byte{huge.pack}); err != ErrFull || d.Bytes() != before {
		t.Errorf("Publish of a range over the budget = %v, bytes %d, want ErrFull and %d", err, d.Bytes(), before)
	}
}

func TestPublishRefusesPacksThatDoNotMatchTheWindowAndLeavesNoFile(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	d, err := Open(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	c, other := makeChain("a", 3), makeChain("b", 3)
	cases := map[string]struct {
		window []gitpack.SHA
		packs  [][]byte
	}{
		"a commit outside the window": {c.window[:2], [][]byte{c.pack}},
		"a window commit in no pack":  {append([]gitpack.SHA{other.window[0]}, c.window...), [][]byte{c.pack}},
		"a damaged pack":              {c.window, [][]byte{c.pack[:len(c.pack)-3]}},
	}
	for name, tc := range cases {
		if _, err := d.Publish(context.Background(), tc.window, tc.packs); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if _, names := dirBytes(t, path); len(names) != 0 {
		t.Errorf("a refused answer left %v", names)
	}
	if d.Bytes() != 0 {
		t.Error("a refused answer became visible")
	}
}

func TestReadsWhilePublishAndEvictionRunReturnTheRightBytesOrAMiss(t *testing.T) {
	t.Parallel()
	first := makeChain("r0", 4)
	d := open(t, int64(len(first.pack))*3)
	chains := []chain{first}
	for i := 1; i < 6; i++ {
		chains = append(chains, makeChain(fmt.Sprint("r", i), 4))
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				for _, c := range chains {
					for s, want := range c.objs {
						if _, got, ok := d.Object(s); ok && string(got) != string(want) {
							t.Errorf("Object(%s) = %q, want %q", s, got, want)
							return
						}
					}
				}
			}
		}()
	}
	for _, c := range chains {
		publish(t, d, c)
	}
	wg.Wait()
	if d.Bytes() > d.cap {
		t.Errorf("the directory holds %d bytes over the budget %d", d.Bytes(), d.cap)
	}
}

func TestAStagingFileThatAFailedWriteLeftDoesNotBlockTheNextPublish(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	d, err := Open(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"r-0-0.idx", "r-0-0.pack", catalogName} {
		if err := os.WriteFile(filepath.Join(path, stagingName, n), []byte("half"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	publish(t, d, makeChain("a", 3))
}

func TestACatalogRangeWithoutCommitsIsDroppedAtOpen(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	d, err := Open(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	c := makeChain("a", 3)
	publish(t, d, c)
	empty := `{"v":1,"next":1,"ranges":[{"id":0,"commits":[],"packs":["r-0-0"]}]}`
	if err := os.WriteFile(filepath.Join(path, catalogName), []byte(empty), 0o600); err != nil {
		t.Fatal(err)
	}
	d2, err := Open(path, 1<<20)
	if err != nil || d2.Bytes() != 0 || d2.Stats.BadPacks.Load() != 1 {
		t.Errorf("Open = %v, bytes %d, bad packs %d, want an empty directory and one bad pack", err, d2.Bytes(), d2.Stats.BadPacks.Load())
	}
}

func TestADamagedCopyInANewerRangeIsRemovedAndTheOlderCopyAnswers(t *testing.T) {
	t.Parallel()
	path := t.TempDir()
	d, err := Open(path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	c := makeChain("a", 4)
	publish(t, d, c)
	publish(t, d, c)
	f, err := os.OpenFile(filepath.Join(path, "r-1-0.pack"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0xff, 0xff, 0xff, 0xff}, 40); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	for s, want := range c.objs {
		if _, got, ok := d.Object(s); !ok || string(got) != string(want) {
			t.Fatalf("Object(%s) = %q, %v, want the older copy", s, got, ok)
		}
	}
	if _, err := os.Stat(filepath.Join(path, "r-1-0.pack")); err == nil {
		t.Error("the range with the damaged copy is still on disk")
	}
}
