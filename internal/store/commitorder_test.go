package store_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

func TestAPushRefusesACommitOutOfTheGitOrderUnlessTheRepositoryHoldsIt(t *testing.T) {
	t.Parallel()
	tree := gitpack.Object{Type: gitpack.Tree}
	name := gitpack.Hash(tree.Type, tree.Data).String()
	other := gitpack.Object{Type: gitpack.Tree, Data: rawTree("100644 a")}
	late := gitpack.Object{Type: gitpack.Commit, Data: []byte("tree " + name + "\nauthor a <a> 1 +0000\ncommitter a <a> 1 +0000\ntree " + gitpack.Hash(other.Type, other.Data).String() + "\n\nm\n")}
	objs := []gitpack.Object{tree, late}
	pack, idx, _ := gitpack.Build(objs)
	sum := sha256.Sum256(pack)
	w := newWorld(t)
	var order *store.OrderError
	if err := w.svc.ReceivePack(t.Context(), repo, pack, nil); !errors.As(err, &order) || !errors.Is(err, store.ErrInvalid) || order.Commit != gitpack.Hash(late.Type, late.Data) {
		t.Fatalf("a push of a commit with a second tree line = %v, want an OrderError of the commit", err)
	}
	if held, err := w.svc.Has(t.Context(), repo, []gitpack.SHA{gitpack.Hash(late.Type, late.Data)}); err != nil || held[0] {
		t.Errorf("after the refused push the repository holds the commit: %v %v", held, err)
	}
	if err := w.svc.ImportPack(t.Context(), repo, hex.EncodeToString(sum[:]), idx, pack); err != nil {
		t.Fatalf("the import of a repository with such a commit = %v, want it stored", err)
	}
	if err := w.svc.ReceivePack(t.Context(), repo, pack, nil); err != nil {
		t.Errorf("a push that sends the commit again = %v, want it stored", err)
	}
	info, err := w.svc.Commit(t.Context(), repo, gitpack.Hash(late.Type, late.Data), nil)
	if err != nil || info.Tree.String() != name {
		t.Errorf("the tree of the commit = %v %v, want %s", info.Tree, err, name)
	}
}
