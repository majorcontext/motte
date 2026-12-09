package gitpack

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

func TestIndexPackIndexesADeltaPackSoThatEveryObjectReads(t *testing.T) {
	t.Parallel()
	base := []byte("a base blob that the delta builds on")
	baseName := Hash(Blob, base)
	next := []byte("the object that is stored as a delta")
	pack := packOf(packEntry(3, len(base), nil, base), refDelta(baseName, len(base), next))
	idx, objs, err := IndexPack(context.Background(), pack)
	if err != nil || len(objs) != 2 || objs[1].Name != Hash(Blob, next) || objs[1].Size != int64(len(next)) {
		t.Fatalf("IndexPack = %v, %v", objs, err)
	}
	p, err := NewPack(idx, bytes.NewReader(pack))
	if err != nil {
		t.Fatal(err)
	}
	if _, got, err := p.Get(Hash(Blob, next)); err != nil || !bytes.Equal(got, next) {
		t.Errorf("Get = %q, %v, want the delta object", got, err)
	}
}

func TestIndexPackRefusesAThinPackAndARepeatedObject(t *testing.T) {
	t.Parallel()
	one := []byte("one")
	thin := packOf(refDelta(Hash(Blob, []byte("elsewhere")), 9, one))
	repeat := packOf(packEntry(3, len(one), nil, one), packEntry(3, len(one), nil, one))
	for name, pack := range map[string][]byte{"thin": thin, "repeat": repeat} {
		if _, _, err := IndexPack(context.Background(), pack); err == nil {
			t.Errorf("%s pack: no error", name)
		}
	}
	if _, _, err := IndexPack(context.Background(), []byte("PACK")); !errors.Is(err, ErrCorrupt) {
		t.Errorf("short pack: %v, want ErrCorrupt", err)
	}
}
