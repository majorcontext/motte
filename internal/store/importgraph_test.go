package store_test

import (
	"fmt"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

func TestAnImportGivesAGraphRecordToACommitThatItsPackStoresAsADelta(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	tree, root := commitOf(gitpack.Hash(gitpack.Blob, nil))
	child := []byte(fmt.Sprintf("tree %s\nparent %s\nauthor a <a@b> 2 +0000\ncommitter a <a@b> 2 +0000\n\nchild\n", tree.name, root.name))
	d := insertDelta(root.size, child)
	base := root.name
	importRaw(t, w, []rawEntry{tree, root, {name: gitpack.Hash(gitpack.Commit, child), typ: 7, size: len(d), base: &base, z: deflated(d)}})
	if n, err := store.GraphCommits(w.svc, repo); err != nil || n != 2 {
		t.Errorf("the graph of an import of a whole root and a child stored as a delta holds %d commits (%v), want 2", n, err)
	}
}
