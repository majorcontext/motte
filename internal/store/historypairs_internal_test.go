package store

import (
	"errors"
	"fmt"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
)

func TestAHistoryPlanChargesTheTreePairsOfRepeatedSubtrees(t *testing.T) {
	t.Parallel()
	p := &historyPlan{cap: 64 << 10, trees: map[gitpack.SHA]Tree{}, owner: map[gitpack.SHA]int{}, blobs: map[gitpack.SHA]bool{}, sizes: map[gitpack.SHA]int64{}, commit: map[gitpack.SHA]CommitInfo{}}
	var child gitpack.SHA
	for depth := range 11 {
		sha := gitpack.Hash(gitpack.Tree, fmt.Append(nil, depth))
		var tree Tree
		for i := range 3 * min(depth, 1) {
			tree.Entries = append(tree.Entries, Entry{Name: fmt.Sprint(i), Mode: 0o40000, SHA: child})
		}
		p.trees[sha], p.sizes[sha] = tree, int64(30*len(tree.Entries))
		p.held += 3 * p.sizes[sha]
		child = sha
	}
	tip := gitpack.Hash(gitpack.Commit, []byte("tip"))
	p.commit[tip] = CommitInfo{Tree: child}
	ctx, _ := WithStats(t.Context())
	if err := p.diffChunk(ctx, 0, []gitpack.SHA{tip}); err != nil && !errors.Is(err, errHistoryPlanFull) {
		t.Fatal(err)
	}
	if p.pairs > 64 {
		t.Errorf("a plan of 11 distinct trees walked %d tree pairs, want each pair once", p.pairs)
	}
}

func TestAHistoryPlanDiffsASubtreeThatItReachesAtTwoDepthsOnce(t *testing.T) {
	t.Parallel()
	p := &historyPlan{cap: 1 << 20, trees: map[gitpack.SHA]Tree{}, owner: map[gitpack.SHA]int{}, blobs: map[gitpack.SHA]bool{}, sizes: map[gitpack.SHA]int64{}, commit: map[gitpack.SHA]CommitInfo{}}
	tree := func(name string, entries ...Entry) gitpack.SHA {
		sha := gitpack.Hash(gitpack.Tree, []byte(name))
		p.trees[sha] = Tree{Entries: entries}
		return sha
	}
	s := tree("s", Entry{Name: "f", Mode: 0o100644, SHA: gitpack.Hash(gitpack.Blob, []byte("f"))})
	x := tree("x", Entry{Name: "s", Mode: 0o40000, SHA: s})
	root := tree("root", Entry{Name: "a", Mode: 0o40000, SHA: x}, Entry{Name: "b", Mode: 0o40000, SHA: s})
	tip := gitpack.Hash(gitpack.Commit, []byte("tip"))
	p.commit[tip] = CommitInfo{Tree: root}
	ctx, _ := WithStats(t.Context())
	if err := p.diffChunk(ctx, 0, []gitpack.SHA{tip}); err != nil {
		t.Fatal(err)
	}
	if p.pairs != 3 {
		t.Errorf("a plan of 3 trees diffed %d tree pairs, want 3", p.pairs)
	}
}

func TestTheHoldOfAHistoryAnswerCountsThePlacesOfEachPackWriter(t *testing.T) {
	t.Parallel()
	objects := 2 * placeBatch
	if got, want := historyHold(0, 0, objects, 0)-historyHold(0, 0, 0, 0)-256*int64(objects), historyPackWriters*CopyPlaceBytes(objects); got < want {
		t.Errorf("the hold of %d objects counts %d bytes of places, want %d for %d writers", objects, got, want, historyPackWriters)
	}
}
