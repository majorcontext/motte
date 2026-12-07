package store

import (
	"slices"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
)

func TestCommitReadersTakeOnlyTheLeadingTreeAndParents(t *testing.T) {
	t.Parallel()
	tree, parent := gitpack.Hash(gitpack.Tree, nil), gitpack.Hash(gitpack.Blob, []byte("p"))
	later, laterParent := gitpack.Hash(gitpack.Blob, []byte("t")), gitpack.Hash(gitpack.Blob, []byte("q"))
	data := []byte("tree " + tree.String() + "\nparent " + parent.String() + "\nauthor a <a@b> 1 +0000\ncommitter a <a@b> 2 +0000\n" +
		"tree " + later.String() + "\nparent " + laterParent.String() + "\n\nm\n")
	rec, ok := commitRecord(gitpack.Hash(gitpack.Commit, data), data)
	if !ok || rec.Tree != tree || !slices.Equal(rec.Parents, [][20]byte{parent}) {
		t.Errorf("commitRecord = tree %v parents %v, %v; want tree %v parents [%v]", rec.Tree, rec.Parents, ok, tree, parent)
	}
	info, err := parseCommitInfo(gitpack.Commit, data)
	if err != nil || info.Tree != tree || !slices.Equal(info.Parents, []gitpack.SHA{parent}) {
		t.Errorf("parseCommitInfo = tree %v parents %v, %v; want tree %v parents [%v]", info.Tree, info.Parents, err, tree, parent)
	}
}
