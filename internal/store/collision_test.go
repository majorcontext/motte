package store_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

// attacked reports the mark of an attack for the bytes "attack": no git object with a real mark is known.
type attacked struct {
	gitpack.Detector
	seen bool
}

func (a *attacked) Write(p []byte) (int, error) {
	a.seen = a.seen || bytes.Contains(p, []byte("attack"))
	return a.Detector.Write(p)
}

func (a *attacked) CollisionResistantSum(b []byte) ([]byte, bool) {
	sum := a.Sum(b)
	if a.seen {
		sum[len(b)] ^= 1
	}
	return sum, a.seen
}

func TestEveryWayInRefusesAnObjectWithTheMarkOfACollisionAttack(t *testing.T) {
	t.Parallel()
	objs := []gitpack.Object{{Type: gitpack.Blob, Data: []byte("fine")}, {Type: gitpack.Blob, Data: []byte("attack")}}
	large := append([]byte("attack"), make([]byte, gitpack.MaxObjectBytes)...)
	pack, idx, names := gitpack.Build(objs)
	sum := sha256.Sum256(pack)
	for name, put := range map[string]func(w *world) error{
		"objects": func(w *world) error { _, err := w.svc.PutObjects(t.Context(), repo, objs); return err },
		"small":   func(w *world) error { _, err := w.svc.Name(t.Context(), repo, objs[1]); return err },
		"push":    func(w *world) error { return w.svc.ReceivePack(t.Context(), repo, pack, nil) },
		"import": func(w *world) error {
			return w.svc.ImportPack(t.Context(), repo, hex.EncodeToString(sum[:]), idx, pack)
		},
		"large": func(w *world) error {
			names[1] = gitpack.Hash(gitpack.Blob, large)
			return w.svc.PutBlob(t.Context(), repo, names[1], int64(len(large)), bytes.NewReader(large))
		},
	} {
		w := newWorld(t)
		store.SetNames(w.svc, func() gitpack.Detector { return &attacked{Detector: gitpack.NewDetector()} })
		names[1] = gitpack.Hash(gitpack.Blob, objs[1].Data)
		var refused *gitpack.CollisionError
		if err := put(w); !errors.Is(err, store.ErrInvalid) || !errors.As(err, &refused) || refused.Name != names[1] {
			t.Errorf("%s = %v, want a refusal of %v", name, err, names[1])
		}
		if held, err := w.svc.Has(t.Context(), repo, names); err != nil || held[0] || held[1] {
			t.Errorf("%s stored %v, %v, want nothing", name, held, err)
		}
	}
}
