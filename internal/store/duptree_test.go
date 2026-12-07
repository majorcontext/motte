package store_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/store"
)

func rawTree(entries ...string) []byte {
	var b []byte
	for i, e := range entries {
		b = append(b, e...)
		b = append(b, 0)
		b = append(b, filled(byte(i+1))...)
	}
	return b
}

func filled(v byte) []byte {
	out := make([]byte, 20)
	for i := range out {
		out[i] = v
	}
	return out
}

func TestAServerRefusesAndDoesNotReadATreeThatNamesAnEntryTwice(t *testing.T) {
	t.Parallel()
	dup := rawTree("120000 a", "100755 a")
	ok := rawTree("100644 a", "100644 b")
	objs := []gitpack.Object{{Type: gitpack.Tree, Data: dup}}
	pack, idx, _ := gitpack.Build(objs)
	sum := sha256.Sum256(pack)
	id := hex.EncodeToString(sum[:])
	for name, put := range map[string]func(w *world) error{
		"objects": func(w *world) error { _, err := w.svc.PutObjects(t.Context(), repo, objs); return err },
		"push":    func(w *world) error { return w.svc.ReceivePack(t.Context(), repo, pack, nil) },
		"import":  func(w *world) error { return w.svc.ImportPack(t.Context(), repo, id, idx, pack) },
	} {
		if err := put(newWorld(t)); !errors.Is(err, store.ErrDuplicateName) || !errors.Is(err, store.ErrInvalid) {
			t.Errorf("%s: a tree with two entries named a = %v, want ErrDuplicateName", name, err)
		}
	}
	w := newWorld(t)
	if _, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Tree, Data: ok}}); err != nil {
		t.Errorf("a tree with distinct names = %v, want it stored", err)
	}
	if err := w.svc.PutPackUnchecked(t.Context(), repo, id, idx, pack); err != nil {
		t.Fatal(err)
	}
	_, err := w.svc.TreeBulk(t.Context(), repo, gitpack.Hash(gitpack.Tree, dup), 10, func(int64) error { return nil })
	if !errors.Is(err, store.ErrDuplicateName) {
		t.Errorf("TreeBulk of a stored tree with two entries named a = %v, want ErrDuplicateName", err)
	}
}
