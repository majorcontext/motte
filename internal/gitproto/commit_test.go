package gitproto

import (
	"slices"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
)

func TestParseCommitReadsOnlyTheLeadingTreeAndParents(t *testing.T) {
	t.Parallel()
	tree, parent := gitpack.Hash(gitpack.Tree, nil), gitpack.Hash(gitpack.Blob, []byte("p"))
	later, laterParent := gitpack.Hash(gitpack.Blob, []byte("t")), gitpack.Hash(gitpack.Blob, []byte("q"))
	data := []byte("tree " + tree.String() + "\nparent " + parent.String() + "\nauthor a <a@b> 1 +0000\ncommitter a <a@b> 2 +0000\n" +
		"tree " + later.String() + "\nparent " + laterParent.String() + "\n\nm\n")
	n, ok := parseCommit(gitpack.Hash(gitpack.Commit, data), data)
	if !ok || n.tree != tree || !slices.Equal(n.parents, []gitpack.SHA{parent}) || n.when != 2 {
		t.Errorf("parseCommit = tree %v parents %v when %d, %v; want tree %v parents [%v] when 2, as git reads the header", n.tree, n.parents, n.when, ok, tree, parent)
	}
}
