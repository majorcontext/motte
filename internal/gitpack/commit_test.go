package gitpack_test

import (
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
)

func TestTheHeadOfACommitIsItsFirstTreeLineAndTheParentsDirectlyAfterIt(t *testing.T) {
	t.Parallel()
	a, b, c := strings.Repeat("a", 40), strings.Repeat("b", 40), strings.Repeat("c", 40)
	who := "author a <a> 1 +0000\ncommitter a <a> 1 +0000\n"
	for _, tc := range []struct {
		name, data    string
		parents       []string
		read, ordered bool
	}{
		{"root", "tree " + a + "\n" + who + "\nm\n", nil, true, true},
		{"merge", "tree " + a + "\nparent " + b + "\nparent " + c + "\n" + who + "\nm\n", []string{b, c}, true, true},
		{"no message", "tree " + a + "\n" + who, nil, true, true},
		{"upper case", "tree " + strings.ToUpper(a) + "\nparent " + strings.ToUpper(b) + "\n" + who + "\n", []string{b}, true, true},
		{"words in the message and in a folded header", "tree " + a + "\n" + who + "gpgsig x\n tree y\n parent z\n\ntree " + b + "\nparent " + c + "\n", nil, true, true},
		{"second tree", "tree " + a + "\ntree " + b + "\n" + who + "\n", nil, true, false},
		{"tree after the parents", "tree " + a + "\nparent " + b + "\ntree " + c + "\n" + who + "\n", []string{b}, true, false},
		{"parent after the author", "tree " + a + "\nparent " + b + "\nauthor a <a> 1 +0000\nparent " + c + "\n\n", []string{b}, true, false},
		{"parent before the tree", "parent " + b + "\ntree " + a + "\n" + who + "\n", nil, false, false},
		{"author before the tree", who + "tree " + a + "\n\n", nil, false, false},
		{"long tree name", "tree " + a + "a\n" + who + "\n", nil, false, false},
		{"short parent name", "tree " + a + "\nparent " + b[1:] + "\n" + who + "\n", nil, false, false},
		{"ends with the tree", "tree " + a + "\n", nil, true, false},
		{"ends with a parent", "tree " + a + "\nparent " + b + "\n", []string{b}, true, false},
		{"empty", "", nil, false, false},
	} {
		tree, parents, _, ok := gitpack.CommitHead([]byte(tc.data))
		var got []string
		for _, p := range parents {
			got = append(got, p.String())
		}
		if ok != tc.read || ok && (tree.String() != a || !slices.Equal(got, tc.parents)) {
			t.Errorf("%s: CommitHead = %s %v %v, want %s %v %v", tc.name, tree, got, ok, a, tc.parents, tc.read)
		}
		if got := gitpack.CommitInOrder([]byte(tc.data)); got != tc.ordered {
			t.Errorf("%s: CommitInOrder = %v, want %v", tc.name, got, tc.ordered)
		}
	}
}
