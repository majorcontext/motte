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

type ahead struct {
	*chain
	batches []int
}

func (a *ahead) Prefetch(_ context.Context, ids []history.SHA) { a.batches = append(a.batches, len(ids)) }

func (a *ahead) Peek(_ context.Context, ids []history.SHA) map[history.SHA][]history.Entry {
	out := map[history.SHA][]history.Entry{}
	for _, id := range ids {
		out[id] = a.trees[id]
	}
	return out
}

func TestADiffOfASourceThatPrefetchesAsksForEachLevelOnceAndFindsTheSameChanges(t *testing.T) {
	t.Parallel()
	c := &chain{trees: map[history.SHA][]history.Entry{}}
	blob := func(s string) history.SHA { return gitpack.Hash(gitpack.Blob, []byte(s)) }
	tree := func(es ...history.Entry) history.SHA {
		sha := gitpack.Hash(gitpack.Tree, fmt.Appendf(nil, "%v", es))
		c.trees[sha] = es
		return sha
	}
	file := func(n, s string) history.Entry { return history.Entry{Name: []byte(n), Mode: 0o100644, SHA: blob(s)} }
	dir := func(n string, sha history.SHA) history.Entry { return history.Entry{Name: []byte(n), Mode: 0o40000, SHA: sha} }
	oldRoot := tree(dir("a", tree(dir("x", tree(file("f", "1"))))), dir("b", tree(file("g", "1"))))
	newRoot := tree(dir("a", tree(dir("x", tree(file("f", "2"))))), dir("b", tree(file("g", "2"))))
	run := func(src history.Source) []string {
		var got []string
		if _, err := history.Diff(t.Context(), src, &oldRoot, &newRoot, nil, 0, func(ch history.Change) history.Verdict {
			got = append(got, string(ch.Path))
			return history.Take
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	a := &ahead{chain: c}
	if got, want := run(a), run(c); !slices.Equal(got, want) || len(got) != 2 {
		t.Errorf("changes with prefetch %q, without %q, want the same two", got, want)
	}
	if !slices.Equal(a.batches, []int{2, 4, 2}) {
		t.Errorf("prefetch batches %v, want one for each of the three levels: [2 4 2]", a.batches)
	}
}
