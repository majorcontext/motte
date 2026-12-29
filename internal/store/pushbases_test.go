package store_test

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

func TestAPushCountsEachLinkOfTheStoredBasesOfItsDeltas(t *testing.T) {
	t.Parallel()
	for _, size := range []int{4096, 16} {
		pushOnAChain(t, size)
	}
}

func pushOnAChain(t *testing.T, size int) {
	const links = 8
	cost := int64(size) + 2<<10
	w := newWorld(t)
	body := []byte("PACK\x00\x00\x00\x02\x00\x00\x00\x09")
	var names []gitpack.SHA
	var es []gitpack.IdxEntry
	for i := range links + 1 {
		data := noise(uint64(i), size)
		entry := entryBytes(3, nil, data)
		if i > 0 {
			entry = entryBytes(7, names[i-1][:], insertDelta(size, data))
		}
		names = append(names, gitpack.Hash(gitpack.Blob, data))
		es = append(es, gitpack.IdxEntry{Name: names[i], Off: uint32(len(body))})
		body = append(body, entry...)
	}
	sum := sha1.Sum(body)
	pack := append(body, sum[:]...)
	id := sha256.Sum256(pack)
	slices.SortFunc(es, func(a, b gitpack.IdxEntry) int { return bytes.Compare(a.Name[:], b.Name[:]) })
	if err := w.svc.ImportPack(t.Context(), repo, hex.EncodeToString(id[:]), gitpack.BuildIdx(es, sum), pack); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name  string
		base  gitpack.SHA
		limit int64
		want  error
	}{
		{"a base that is stored whole", names[0], 3 * cost, nil},
		{"a base at the end of a chain", names[links], cost * links, store.ErrTooLarge},
		{"a base at the end of a chain under a higher limit", names[links], 6 * cost * links, nil},
	} {
		svc := w.cold()
		store.SetMaxPushBases(svc, c.limit)
		if err := svc.ReceivePack(t.Context(), repo, thinPack(c.base, size, []byte("the result of the push")), nil); !errors.Is(err, c.want) {
			t.Errorf("%s, with objects of %d bytes: %v, want %v", c.name, size, err, c.want)
		}
	}
}
