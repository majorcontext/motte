package history_test

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/history"
)

type chain struct {
	trees map[history.SHA][]history.Entry
	reads int
}

func (c *chain) Tree(_ context.Context, id history.SHA) ([]history.Entry, error) {
	c.reads++
	return c.trees[id], nil
}

func deepChain(depth int, name []byte, leaf string) (*chain, history.SHA) {
	c := &chain{trees: map[history.SHA][]history.Entry{}}
	child := gitpack.Hash(gitpack.Tree, []byte(leaf))
	c.trees[child] = []history.Entry{{Name: []byte("f"), Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, []byte(leaf))}}
	for i := range depth {
		sha := gitpack.Hash(gitpack.Tree, fmt.Appendf(nil, "%s %d", leaf, i))
		c.trees[sha] = []history.Entry{{Name: name, Mode: 0o40000, SHA: child}}
		child = sha
	}
	return c, child
}

func TestADiffEndsAtATreeDeeperThanTheBoundWithoutWalkingBelowIt(t *testing.T) {
	t.Parallel()
	name := bytes.Repeat([]byte("d"), 100)
	c, tip := deepChain(600, name, "deep")
	var got []history.Change
	complete, err := history.Diff(t.Context(), c, nil, &tip, nil, 1000, func(ch history.Change) history.Verdict {
		got = append(got, ch)
		return history.Refuse
	})
	if err != nil || complete || len(got) != 1 || len(got[0].Path) <= 1000 || len(got[0].Path) > 1000+len(name)+1 || got[0].Old != nil || got[0].New != nil {
		t.Errorf("a walk of 600 levels under a bound of 1000 bytes: %v, complete %v, %d changes, want one refusal that names the tree", err, complete, len(got))
	}
	if c.reads > 12 {
		t.Errorf("the walk read %d trees, want at most 12 for a bound that 11 levels pass", c.reads)
	}
}

func TestADiffWithinTheBoundSeesTheLeafAtTheBottom(t *testing.T) {
	t.Parallel()
	c, tip := deepChain(20, []byte("d"), "shallow")
	var path string
	complete, err := history.Diff(t.Context(), c, nil, &tip, nil, 1000, func(ch history.Change) history.Verdict {
		path = string(ch.Path)
		return history.Take
	})
	if err != nil || !complete || path != "d/d/d/d/d/d/d/d/d/d/d/d/d/d/d/d/d/d/d/d/f" {
		t.Errorf("a walk of 20 levels: %v, complete %v, path %q", err, complete, path)
	}
}

func TestADiffKeepsAnEmptyDirectoryWhoseNameFillsTheBound(t *testing.T) {
	t.Parallel()
	empty := gitpack.Hash(gitpack.Tree, nil)
	file := gitpack.Hash(gitpack.Blob, []byte("b"))
	for _, tc := range []struct {
		name int
		want []string
	}{{1000, []string{"b"}}, {1001, []string{strings.Repeat("a", 1001) + "/"}}} {
		root := gitpack.Hash(gitpack.Tree, []byte("root"))
		c := &chain{trees: map[history.SHA][]history.Entry{
			empty: nil,
			root:  {{Name: bytes.Repeat([]byte("a"), tc.name), Mode: 0o40000, SHA: empty}, {Name: []byte("b"), Mode: 0o100644, SHA: file}},
		}}
		var got []string
		_, err := history.Diff(t.Context(), c, nil, &root, nil, 1000, func(ch history.Change) history.Verdict {
			got = append(got, string(ch.Path))
			return history.Take
		})
		if err != nil || !slices.Equal(got, tc.want) {
			t.Errorf("an empty directory named with %d bytes under a bound of 1000: %v, %q", tc.name, err, got)
		}
	}
}

func TestDirPairsNamesTheDirectoriesThatTheTwoSidesDoNotShare(t *testing.T) {
	t.Parallel()
	sha := func(b byte) history.SHA { return history.SHA{b} }
	dir := func(name string, b byte) history.Entry {
		return history.Entry{Name: []byte(name), Mode: 0o40000, SHA: sha(b)}
	}
	file := func(name string, b byte) history.Entry {
		return history.Entry{Name: []byte(name), Mode: 0o100644, SHA: sha(b)}
	}
	ea := []history.Entry{dir("a", 1), dir("b", 2), file("f", 3), dir("only-a", 4)}
	eb := []history.Entry{dir("a", 1), dir("b", 9), file("f", 8), dir("only-b", 5)}
	var got [][2]*history.SHA
	history.DirPairs(ea, eb, func(a, b *history.SHA) bool { got = append(got, [2]*history.SHA{a, b}); return true })
	want := []struct{ a, b byte }{{2, 9}, {4, 0}, {0, 5}}
	if len(got) != len(want) {
		t.Fatalf("pairs = %d, want %d", len(got), len(want))
	}
	for i, w := range want {
		if (got[i][0] == nil) != (w.a == 0) || (got[i][1] == nil) != (w.b == 0) || (w.a != 0 && got[i][0][0] != w.a) || (w.b != 0 && got[i][1][0] != w.b) {
			t.Errorf("pair %d = %v %v, want %d %d", i, got[i][0], got[i][1], w.a, w.b)
		}
	}
}

func TestDirPairsStopsWhenItsCallbackSaysSo(t *testing.T) {
	t.Parallel()
	dir := func(name string, b byte) history.Entry {
		return history.Entry{Name: []byte(name), Mode: 0o40000, SHA: history.SHA{b}}
	}
	n := 0
	history.DirPairs([]history.Entry{dir("a", 1), dir("b", 2)}, nil, func(a, b *history.SHA) bool { n++; return false })
	if n != 1 {
		t.Errorf("the callback ran %d times after it asked to stop, want 1", n)
	}
}
