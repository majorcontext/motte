package land

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
)

type mem map[gitpack.SHA]gitpack.Object

func (m mem) Get(_ context.Context, sha gitpack.SHA, _ func(int64) error) (gitpack.Type, []byte, error) {
	o, ok := m[sha]
	if !ok {
		return 0, nil, errors.New("missing")
	}
	return o.Type, o.Data, nil
}

// deltas is a source whose reads go through links of a chain, each of which holds base bytes beside the object.
type deltas struct {
	mem
	base  int64
	links int
}

func (d deltas) Get(ctx context.Context, sha gitpack.SHA, before func(int64) error) (gitpack.Type, []byte, error) {
	for range d.links {
		if err := before(d.base); err != nil {
			return 0, nil, err
		}
	}
	return d.mem.Get(ctx, sha, before)
}

func (m mem) put(t gitpack.Type, data []byte) gitpack.SHA {
	sha := gitpack.Hash(t, data)
	m[sha] = gitpack.Object{Type: t, Data: data}
	return sha
}

// tree stores a tree of files, written as path to content.
func (m mem) tree(files map[string]string) gitpack.SHA {
	b := m.batch(gitpack.SHA{})
	var changes []Change
	for p, c := range files {
		e := Entry{Mode: 0o100644, SHA: m.put(gitpack.Blob, []byte(c))}
		changes = append(changes, Change{Path: p, New: &e})
	}
	root, err := b.apply(context.Background(), gitpack.SHA{}, changes)
	if err != nil {
		panic(err)
	}
	for _, o := range b.objs {
		m.put(o.Type, o.Data)
	}
	return root
}

func (m mem) commit(parent gitpack.SHA, tree gitpack.SHA, extra string) gitpack.SHA {
	p := ""
	if parent != (gitpack.SHA{}) {
		p = "parent " + parent.String() + "\n"
	}
	return m.put(gitpack.Commit, fmt.Appendf(nil, "tree %s\n%sauthor A <a@x> 1 +0100\ncommitter C <c@x> 2 +0200\n%s\nmsg\n", tree, p, extra))
}

func (m mem) batch(tip gitpack.SHA) *Batch { return m.batchWith(tip, Options{}) }

func (m mem) batchWith(tip gitpack.SHA, o Options) *Batch {
	return NewBatch(m, func(int64) error { return nil }, tip, nil, o)
}

func (m mem) files(t *testing.T, commit gitpack.SHA) []string {
	t.Helper()
	b := m.batch(commit)
	c, err := b.commit(context.Background(), commit)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	err = b.leaves(context.Background(), c.Tree, "", false, func(p string, e Entry) error {
		_, blob, _ := m.Get(nil, e.SHA, nil)
		out = append(out, p+"="+string(blob))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestRebaseAppliesTheChangesOnTheTip(t *testing.T) {
	t.Parallel()
	m := mem{}
	base := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "1", "d/x": "1", "d/y": "1"}), "")
	tip := m.commit(base, m.tree(map[string]string{"a": "2", "d/x": "1", "d/y": "1"}), "")
	c1 := m.commit(base, m.tree(map[string]string{"a": "1", "d/x": "9", "d/y": "1", "n": "n"}), "change-id abc\ngpgsig -----BEGIN\n sig\n -----END\n")
	c2 := m.commit(c1, m.tree(map[string]string{"a": "1", "d/x": "9", "n": "n"}), "")
	when := time.Unix(1700000000, 0)
	b := m.batch(tip)
	got, err := b.Land(context.Background(), base, c2, when)
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range b.Objects() {
		m.put(o.Type, o.Data)
	}
	if fmt.Sprint(m.files(t, got.New)) != "[a=2 d/x=9 n=n]" || fmt.Sprint(got.Paths) != "[d/x d/y n]" {
		t.Fatalf("files = %v, paths = %v", m.files(t, got.New), got.Paths)
	}
	_, data, _ := m.Get(nil, got.Commits[0].New, nil)
	text := string(data)
	for _, want := range []string{"parent " + tip.String(), "author A <a@x> 1 +0100\n", "committer C <c@x> 1700000000 +0000\n", "change-id abc\n"} {
		if !strings.Contains(text, want) {
			t.Errorf("commit lacks %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "gpgsig") || strings.Contains(text, "BEGIN") {
		t.Errorf("commit keeps its signature:\n%s", text)
	}
	again := m.batch(tip)
	if got2, _ := again.Land(context.Background(), base, c2, when); got2.New != got.New {
		t.Errorf("same inputs gave %s then %s", got.New, got2.New)
	}
}

func TestConflictsAreFileLevelAndNameTheirPaths(t *testing.T) {
	t.Parallel()
	m := mem{}
	base := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "1", "d/x": "1", "f/g": "1", "z": "1"}), "")
	tip := m.commit(base, m.tree(map[string]string{"a": "2", "d/x": "1", "f/g": "2", "z": "1"}), "")
	for name, tree := range map[string]map[string]string{
		"same file":           {"a": "3", "d/x": "1", "f/g": "1", "z": "1"},
		"file over directory": {"a": "1", "d/x": "1", "f": "file", "z": "1"},
		"directory over file": {"a/b": "1", "d/x": "1", "f/g": "1", "z": "1"},
	} {
		c := m.commit(base, m.tree(tree), "")
		_, err := m.batch(tip).Land(context.Background(), base, c, time.Unix(1, 0))
		var ce *ConflictError
		if !errors.As(err, &ce) {
			t.Errorf("%s: err = %v, want a conflict", name, err)
			continue
		}
		t.Logf("%s: %v", name, ce.Paths)
	}
	clean := m.commit(base, m.tree(map[string]string{"a": "1", "d/x": "7", "f/g": "1", "z": "1"}), "")
	if _, err := m.batch(tip).Land(context.Background(), base, clean, time.Unix(1, 0)); err != nil {
		t.Fatal(err)
	}
}

func TestAnEarlierLandOfTheBatchConflictsWithALaterOne(t *testing.T) {
	t.Parallel()
	m := mem{}
	base := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "1", "b": "1"}), "")
	one := m.commit(base, m.tree(map[string]string{"a": "2", "b": "1"}), "")
	two := m.commit(base, m.tree(map[string]string{"a": "3", "b": "1"}), "")
	three := m.commit(base, m.tree(map[string]string{"a": "1", "b": "3"}), "")
	b := m.batch(base)
	if _, err := b.Land(context.Background(), base, one, time.Unix(1, 0)); err != nil {
		t.Fatal(err)
	}
	var ce *ConflictError
	if _, err := b.Land(context.Background(), base, two, time.Unix(1, 0)); !errors.As(err, &ce) || !slices.Equal(ce.Paths, []string{"a"}) {
		t.Fatalf("err = %v, want a conflict on a", err)
	}
	if l, err := b.Land(context.Background(), base, three, time.Unix(1, 0)); err != nil || l.Old == base {
		t.Fatalf("a land after a refused one = %+v, %v", l, err)
	}
}

func TestFastForwardKeepsTheCommits(t *testing.T) {
	t.Parallel()
	m := mem{}
	base := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "1"}), "")
	head := m.commit(base, m.tree(map[string]string{"a": "1", "b": "1"}), "")
	l, err := m.batch(base).Land(context.Background(), base, head, time.Unix(1, 0))
	if err != nil || !l.FastForward || l.New != head || len(l.Commits) != 0 || fmt.Sprint(l.Paths) != "[b]" {
		t.Fatalf("land = %+v, %v", l, err)
	}
}

func TestARangeThatCannotLandIsInvalid(t *testing.T) {
	t.Parallel()
	m := mem{}
	tree := m.tree(map[string]string{"a": "1"})
	base := m.commit(gitpack.SHA{}, tree, "")
	other := m.commit(gitpack.SHA{}, tree, "x y\n")
	side := m.commit(base, tree, "x z\n")
	merge := m.put(gitpack.Commit, fmt.Appendf(nil, "tree %s\nparent %s\nparent %s\nauthor A <a@x> 1 +0000\ncommitter C <c@x> 1 +0000\n\nmerge\n", tree, base, side))
	for name, head := range map[string]gitpack.SHA{"unrelated": other, "merge": merge} {
		var inv Invalid
		if _, err := m.batch(base).Land(context.Background(), base, head, time.Unix(1, 0)); !errors.As(err, &inv) {
			t.Errorf("%s: err = %v, want Invalid", name, err)
		}
	}
}

func TestFastForwardRefusesAPathThatIsNotUTF8(t *testing.T) {
	t.Parallel()
	m := mem{}
	base := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "1"}), "")
	head := m.commit(base, m.tree(map[string]string{"a": "1", "\xff": "1"}), "")
	var inv Invalid
	if _, err := m.batch(base).Land(context.Background(), base, head, time.Unix(1, 0)); !errors.As(err, &inv) {
		t.Fatalf("err = %v, want Invalid: a log row cannot keep the path", err)
	}
}

func TestTheLimitCountsDistinctPaths(t *testing.T) {
	t.Parallel()
	m := mem{}
	files := func(v string) map[string]string { return map[string]string{"a": v, "b": v, "c": v} }
	base := m.commit(gitpack.SHA{}, m.tree(files("0")), "")
	tip := m.commit(base, m.tree(map[string]string{"a": "0", "b": "0", "c": "0", "z": "z"}), "")
	one := m.commit(base, m.tree(files("1")), "")
	two := m.commit(one, m.tree(files("2")), "")
	if _, err := m.batchWith(tip, Options{MaxChangedPaths: 3}).Land(context.Background(), base, two, time.Unix(1, 0)); err != nil {
		t.Fatalf("two commits that edit the same 3 paths: %v", err)
	}
	four := m.commit(two, m.tree(map[string]string{"a": "2", "b": "2", "c": "2", "d": "1"}), "")
	if _, err := m.batchWith(base, Options{MaxChangedPaths: 3}).Land(context.Background(), base, four, time.Unix(1, 0)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("4 distinct paths: err = %v, want ErrTooLarge", err)
	}
}

func TestFastForwardChecksEveryCommitOfTheRange(t *testing.T) {
	t.Parallel()
	m := mem{}
	base := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "1"}), "")
	mid := m.commit(base, m.tree(map[string]string{"a": "1", "\xff": "1"}), "")
	head := m.commit(mid, m.tree(map[string]string{"a": "1"}), "")
	var inv Invalid
	if _, err := m.batch(base).Land(context.Background(), base, head, time.Unix(1, 0)); !errors.As(err, &inv) {
		t.Fatalf("err = %v, want Invalid for the path that the middle commit adds", err)
	}
}

func TestTheCacheOfBaseDiffsIsBounded(t *testing.T) {
	t.Parallel()
	m := mem{}
	start := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "0"}), "")
	b := m.batchWith(start, Options{MaxChangedPaths: 4})
	for i := range 5 {
		other := m.commit(gitpack.SHA{}, m.tree(map[string]string{fmt.Sprint("x", i): "1", fmt.Sprint("y", i): "1"}), "")
		if ok, err := b.before(context.Background(), other, func(string) error { return nil }); err != nil || !ok {
			t.Fatalf("before = %v, %v", ok, err)
		}
		if b.cached > b.maxPaths {
			t.Fatalf("cache holds %d paths, want at most %d", b.cached, b.maxPaths)
		}
	}
}

func TestALandThatMakesAnObjectAboveTheLimitFailsAloneAndLeavesNoTrace(t *testing.T) {
	t.Parallel()
	m := mem{}
	base := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "1"}), "")
	one := m.commit(base, m.tree(map[string]string{"a": "1", "b": "1"}), "")
	two := m.commit(base, m.tree(map[string]string{"a": "1", "c": "1"}), "")
	tip := m.commit(base, m.tree(map[string]string{"a": "1", "d": "1"}), "")
	b := m.batch(tip)
	b.maxObj = 1 << 20
	if _, err := b.Land(context.Background(), base, one, time.Unix(1, 0)); err != nil {
		t.Fatal(err)
	}
	held := b.Bytes()
	b.maxObj = 100
	if _, err := b.Land(context.Background(), base, two, time.Unix(1, 0)); !errors.Is(err, ErrTooLarge) || b.Bytes() != held {
		t.Fatalf("err = %v, bytes = %d, want ErrTooLarge and %d", err, b.Bytes(), held)
	}
	wrong := m.tree(map[string]string{"x": "1"})
	if _, err := b.LandExpecting(context.Background(), base, two, time.Unix(1, 0), &wrong); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("with a stale expect_tree: err = %v, want ErrTooLarge before the tree compare", err)
	}
	b.maxObj = 1 << 20
	if _, err := b.Land(context.Background(), base, two, time.Unix(1, 0)); err != nil {
		t.Fatalf("a land after the refused one: %v", err)
	}
}

func TestEveryClashingPathIsCheckedBeyondTheCapOfTheConflictList(t *testing.T) {
	t.Parallel()
	m := mem{}
	text := func(edits map[int]string) string {
		var b strings.Builder
		for i := 1; i <= 10; i++ {
			b.WriteString(cmp.Or(edits[i], "line") + "\n")
		}
		return b.String()
	}
	base, tip, mine := map[string]string{}, map[string]string{}, map[string]string{}
	for i := range MaxConflictPaths + 1 {
		name := fmt.Sprintf("f%04d", i)
		base[name], tip[name], mine[name] = text(nil), text(map[int]string{2: "tip"}), text(map[int]string{8: "mine"})
	}
	mine[fmt.Sprintf("f%04d", MaxConflictPaths)] = text(map[int]string{2: "mine"})
	b0 := m.commit(gitpack.SHA{}, m.tree(base), "")
	tipC, change := m.commit(b0, m.tree(tip), ""), m.commit(b0, m.tree(mine), "")
	var ce *ConflictError
	if _, err := m.batch(tipC).Land(context.Background(), b0, change, time.Unix(1, 0)); !errors.As(err, &ce) || len(ce.Paths) != MaxConflictPaths {
		t.Fatalf("err = %v, want a conflict that lists %d paths: the last path clashes on its lines", err, MaxConflictPaths)
	}
}

func TestALandOntoATargetWithAnOversizedNetDiffIsRefused(t *testing.T) {
	t.Parallel()
	m := mem{}
	base := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "0"}), "")
	tip := m.commit(base, m.tree(map[string]string{"a": "0", "t1": "1", "t2": "1", "t3": "1", "t4": "1"}), "")
	head := m.commit(base, m.tree(map[string]string{"a": "0", "z": "1"}), "")
	if _, err := m.batchWith(tip, Options{MaxChangedPaths: 3}).Land(context.Background(), base, head, time.Unix(1, 0)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("err = %v, want ErrTooLarge", err)
	}
}

func TestOptionsSetTheLimitsOfOneBatch(t *testing.T) {
	t.Parallel()
	m := mem{}
	base := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "1"}), "")
	head := m.commit(base, m.tree(map[string]string{"a": "1", "b": "1"}), "")
	tip := m.commit(base, m.tree(map[string]string{"a": "1", "d": "1"}), "")
	if _, err := m.batchWith(tip, Options{MaxObjectBytes: 10}).Land(context.Background(), base, head, time.Unix(1, 0)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("land over MaxObjectBytes: err = %v, want ErrTooLarge", err)
	}
	if _, err := m.batch(tip).Land(context.Background(), base, head, time.Unix(1, 0)); err != nil {
		t.Fatalf("land with the default limits: %v", err)
	}
}

// nested stores depth levels of trees that each name the next one width times, over the tree at the bottom.
func (m mem) nested(depth, width int, bottom gitpack.SHA) gitpack.SHA {
	for range depth {
		var es []Entry
		for i := range width {
			es = append(es, Entry{Name: fmt.Sprintf("d%d", i), Mode: dirMode, SHA: bottom})
		}
		bottom = m.put(gitpack.Tree, encodeTree(es))
	}
	return bottom
}

func TestALandCountsEachEntryThatItVisits(t *testing.T) {
	t.Parallel()
	m := mem{}
	leaf := m.tree(map[string]string{"f": "1"})
	base := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "1"}), "")
	tip := m.commit(base, m.tree(map[string]string{"a": "1", "t": "1"}), "")
	empty := m.put(gitpack.Tree, nil)
	for name, tc := range map[string]struct {
		tree gitpack.SHA
		o    Options
		want error
	}{
		"directories with no leaf": {m.nested(20, 2, empty), Options{MaxSteps: 1 << 16}, ErrTooLarge},
		"leaves of one tree":       {m.nested(8, 2, leaf), Options{MaxChangedPaths: 100}, ErrTooLarge},
		"a deep tree":              {m.nested(maxDepth+1, 1, leaf), Options{}, ErrTooLarge},
		"the deepest tree":         {m.nested(maxDepth, 1, leaf), Options{}, nil},
		"a tree within the limits": {m.nested(100, 1, leaf), Options{}, nil},
	} {
		head := m.commit(base, tc.tree, "")
		for _, on := range []gitpack.SHA{base, tip} {
			b := m.batchWith(on, tc.o)
			if _, err := b.Land(context.Background(), base, head, time.Unix(1, 0)); !errors.Is(err, tc.want) {
				t.Errorf("%s: err = %v, want %v", name, err, tc.want)
			}
			if b.depth != 0 || b.openBytes != 0 || b.Steps() == 0 {
				t.Errorf("%s: the batch ends in %d directories of %d bytes after %d steps", name, b.depth, b.openBytes, b.Steps())
			}
		}
	}
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	head := m.commit(base, m.nested(20, 2, empty), "")
	if _, err := m.batch(tip).Land(gone, base, head, time.Unix(1, 0)); !errors.Is(err, context.Canceled) {
		t.Errorf("a land whose context ended: err = %v", err)
	}
}

func TestALandReadsAgainTheTreesThatItForgot(t *testing.T) {
	t.Parallel()
	m := mem{}
	files := map[string]string{}
	for i := range 200 {
		files[fmt.Sprintf("%s%04d", strings.Repeat("n", 4000), i)] = "0"
	}
	base := m.commit(gitpack.SHA{}, m.tree(files), "")
	files["t"] = "1"
	tip := m.commit(base, m.tree(files), "")
	delete(files, "t")
	head := base
	for i := range 30 {
		files["a"] = fmt.Sprint(i)
		head = m.commit(head, m.tree(files), "")
	}
	b := m.batch(tip)
	got, err := b.Land(context.Background(), base, head, time.Unix(1, 0))
	if err != nil || len(got.Commits) != 30 || b.treeBytes > maxTreeCache {
		t.Fatalf("%d commits, %d bytes of trees kept: %v", len(got.Commits), b.treeBytes, err)
	}
}

func TestALandCountsTheBytesThatItCompares(t *testing.T) {
	t.Parallel()
	m := mem{}
	empty, long := m.put(gitpack.Tree, nil), strings.Repeat("n", 1<<16)
	wide := func(z gitpack.SHA) gitpack.SHA {
		return m.put(gitpack.Tree, encodeTree([]Entry{{Name: long, Mode: 0o100644, SHA: empty}, {Name: "z", Mode: dirMode, SHA: z}}))
	}
	names := m.commit(gitpack.SHA{}, m.nested(8, 2, wide(empty)), "")
	namesHead := m.commit(names, m.nested(8, 2, wide(m.nested(1, 1, empty))), "")
	lines := strings.Repeat("line\n", 4000)
	text := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "0\n" + lines + "0\n"}), "")
	textTip := m.commit(text, m.tree(map[string]string{"a": "1\n" + lines + "0\n"}), "")
	textHead := m.commit(text, m.tree(map[string]string{"a": "0\n" + lines + "1\n"}), "")
	short := strings.Repeat("\n", 4000)
	lone := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "0\n" + short + "0\n"}), "")
	loneTip := m.commit(lone, m.tree(map[string]string{"a": "1\n" + short + "0\n"}), "")
	loneHead := m.commit(lone, m.tree(map[string]string{"a": "0\n" + short + "1\n"}), "")
	padded := m.commit(gitpack.SHA{}, m.put(gitpack.Tree, append(bytes.Repeat([]byte("0"), 1<<18), encodeTree([]Entry{{Name: "a", Mode: 0o100644, SHA: empty}})...)), "")
	paddedHead := m.commit(padded, empty, "")
	for name, c := range map[string]struct{ tip, base, head gitpack.SHA }{
		"names": {names, names, namesHead}, "a line merge": {textTip, text, textHead}, "a merge of short lines": {loneTip, lone, loneHead}, "a long mode": {padded, padded, paddedHead},
	} {
		for steps, want := range map[int]error{0: nil, 3000: ErrTooLarge} {
			if _, err := m.batchWith(c.tip, Options{MaxSteps: steps}).Land(context.Background(), c.base, c.head, time.Unix(1, 0)); !errors.Is(err, want) {
				t.Errorf("%s with %d steps: err = %v, want %v", name, steps, err, want)
			}
		}
	}
}

func TestTheListsOfALandAreBoundedByTheirBytes(t *testing.T) {
	t.Parallel()
	m := mem{}
	files := map[string]string{"a": "0"}
	base := m.commit(gitpack.SHA{}, m.tree(files), "")
	for i := range 100 {
		files[fmt.Sprintf("%s%03d", strings.Repeat("n", 2000), i)] = "1"
	}
	head := m.commit(base, m.tree(files), "")
	if got, err := m.batch(base).Land(context.Background(), base, head, time.Unix(1, 0)); err != nil || !got.Overflow || got.Paths != nil {
		t.Errorf("a land of 200 kB of paths logs %d paths, overflow %v: %v", len(got.Paths), got.Overflow, err)
	}
	set := newPathSet(true, 10)
	if err := set.add("a"); err != nil {
		t.Fatal(err)
	}
	c := newClash(set, 100)
	for i := range 1000 {
		c.add(fmt.Sprintf("a/%03d", i))
	}
	if c.bytes <= 100 || c.bytes > 110 || len(c.result()) != c.bytes/5 {
		t.Errorf("a clash list of at most 100 bytes holds %d paths of %d bytes", len(c.hit), c.bytes)
	}
	many := m.commit(base, m.tree(files), strings.Repeat("x\n", maxHeaders+1))
	if _, err := m.batch(base).Land(context.Background(), base, many, time.Unix(1, 0)); !errors.Is(err, ErrTooLarge) {
		t.Errorf("a commit with more than %d headers: err = %v", maxHeaders, err)
	}
}

func TestALandCountsThePathsOfTheLog(t *testing.T) {
	t.Parallel()
	m := mem{}
	base := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "0"}), "")
	tip := m.commit(base, m.tree(map[string]string{"a": "0", "t": "1"}), "")
	head := m.commit(base, m.tree(map[string]string{"a": "1"}), "")
	log := func(_ context.Context, _ gitpack.SHA, emit func(string) error) (bool, error) {
		for range 5000 {
			if err := emit("t"); err != nil {
				return false, err
			}
		}
		return true, nil
	}
	for steps, want := range map[int]error{0: nil, 5000: ErrTooLarge} {
		b := NewBatch(m, func(int64) error { return nil }, tip, log, Options{MaxSteps: steps})
		if _, err := b.Land(context.Background(), base, head, time.Unix(1, 0)); !errors.Is(err, want) {
			t.Errorf("with %d steps: err = %v, want %v", steps, err, want)
		}
	}
}

func TestALandCountsWhatTheReadsOfDeltasHold(t *testing.T) {
	t.Parallel()
	m, files := mem{}, map[string]string{}
	for i := range 300 {
		files[fmt.Sprintf("d%03d/f", i)] = fmt.Sprint(i)
	}
	base := m.commit(gitpack.SHA{}, m.tree(files), "")
	files["t"] = "0"
	tip := m.commit(base, m.tree(files), "")
	delete(files, "t")
	for p := range files {
		files[p] += "1"
	}
	head := m.commit(base, m.tree(files), "")
	for name, on := range map[string]gitpack.SHA{"a fast-forward": base, "a rebase": tip} {
		for _, c := range []struct {
			base  int64
			links int
			want  error
		}{{64 << 10, 1, nil}, {8 << 10, 100, nil}, {gitpack.MaxObjectBytes, 3, ErrTooLarge}, {1 << 20, 100, ErrTooLarge}, {8, 20000, ErrTooLarge}} {
			b := NewBatch(deltas{m, c.base, c.links}, func(int64) error { return nil }, on, nil, Options{})
			if _, err := b.Land(context.Background(), base, head, time.Unix(1, 0)); !errors.Is(err, c.want) {
				t.Errorf("%s of 300 directories whose trees have %d links of %d bytes: %v, want %v", name, c.links, c.base, err, c.want)
			}
			if held := int64(b.bytes) + b.loaded; c.want == nil && held > 1<<20 {
				t.Errorf("%s of 300 directories holds %d bytes at the end, want the objects without their bases", name, held)
			}
		}
	}
}

func TestALandRefusesANewCommitWithAConflict(t *testing.T) {
	t.Parallel()
	m := mem{}
	header := "jj:trees " + strings.Repeat("1", 40) + " " + strings.Repeat("2", 40) + " " + strings.Repeat("3", 40) + "\n"
	base := m.commit(gitpack.SHA{}, m.tree(map[string]string{"a": "0"}), "")
	open := m.commit(base, m.tree(map[string]string{"a": "1"}), header)
	head := m.commit(open, m.tree(map[string]string{"a": "2"}), "")
	other := m.commit(base, m.tree(map[string]string{"a": "0", "b": "0"}), "")
	for name, c := range map[string]struct {
		tip gitpack.SHA
		ok  bool
	}{"a fast-forward": {base, false}, "a rebase": {other, false}, "a ref that has the commit": {open, true}} {
		_, err := m.batch(c.tip).Land(context.Background(), base, head, time.Unix(1, 0))
		var bad Invalid
		if c.ok && err != nil || !c.ok && (!errors.As(err, &bad) || !strings.Contains(err.Error(), open.String())) {
			t.Errorf("%s: err = %v, want a refusal %v that names %s", name, err, !c.ok, open)
		}
	}
}

func TestACheckInPartsKeepsNoMoreTreesThanOneCheck(t *testing.T) {
	t.Parallel()
	m, files := mem{}, map[string]string{}
	for i := range 250 {
		files[fmt.Sprintf("%s%04d", strings.Repeat("n", 4000), i)] = "0"
	}
	base := m.commit(gitpack.SHA{}, m.tree(files), "")
	b := m.batchWith(base, Options{RefuseNames: true})
	head := base
	for i := range 24 {
		files["a"] = fmt.Sprint(i)
		next := m.commit(head, m.tree(files), "")
		if err := b.Check(t.Context(), head, []gitpack.SHA{next}); err != nil {
			t.Fatal(err)
		}
		head = next
	}
	if b.loaded > maxTreeCache {
		t.Errorf("the trees of 24 parts hold %d bytes, want at most %d", b.loaded, maxTreeCache)
	}
}

// rawEntry is one entry of a tree, of "mode name" and a SHA.
func rawEntry(text string, sha gitpack.SHA) []byte { return append([]byte(text+"\x00"), sha[:]...) }

func TestALandAddsNoRefusedNameAndKeepsTheOldOnes(t *testing.T) {
	t.Parallel()
	m := mem{}
	base := m.commit(gitpack.SHA{}, m.tree(map[string]string{"s/.git/config": "0", "s/a": "0"}), "")
	tip := m.commit(base, m.tree(map[string]string{"s/.git/config": "0", "s/a": "0", "t": "1"}), "")
	leaf := m.put(gitpack.Blob, []byte("1"))
	slash := m.put(gitpack.Tree, rawEntry("40000 x/y", m.put(gitpack.Tree, rawEntry("100644 f", leaf))))
	for head, want := range map[gitpack.SHA]string{
		m.commit(base, slash, ""): `"x/y"`,
		m.commit(base, m.put(gitpack.Tree, rawEntry("100644 a/b", leaf)), ""): `"a/b"`,
	} {
		if _, err := m.batchWith(base, Options{RefuseNames: true}).Land(context.Background(), base, head, time.Unix(1, 0)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("a name with a slash: err = %v, want a refusal of %s", err, want)
		}
	}
	for name, c := range map[string]struct {
		files map[string]string
		path  string
	}{
		"work beside the old entry": {map[string]string{"s/.git/config": "0", "s/a": "1"}, ""},
		"a removal":                 {map[string]string{"s/a": "0"}, ""},
		"a change of the old entry": {map[string]string{"s/.git/config": "1", "s/a": "0"}, `"s/.git"`},
		"a new entry":               {map[string]string{"s/.git/config": "0", "s/a": "0", "n/.JJ/x": "1"}, `"n/.JJ"`},
		"a name of no file":         {map[string]string{"s/.git/config": "0", "s/a": "0", "n/../x": "1"}, `"n/.."`},
	} {
		head := m.commit(base, m.tree(c.files), "")
		for _, on := range []gitpack.SHA{base, tip} {
			if _, err := m.batch(on).Land(context.Background(), base, head, time.Unix(1, 0)); err != nil {
				t.Errorf("%s, with the check off: %v", name, err)
			}
			_, err := m.batchWith(on, Options{RefuseNames: true}).Land(context.Background(), base, head, time.Unix(1, 0))
			var bad Invalid
			if c.path == "" && err != nil || c.path != "" && (!errors.As(err, &bad) || !strings.Contains(err.Error(), c.path)) {
				t.Errorf("%s: err = %v, want a refusal of %q", name, err, c.path)
			}
		}
	}
}
