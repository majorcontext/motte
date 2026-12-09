package store

import (
	"testing"

	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/npack"
)

func TestASliceOfTwoNativeFilesFitsTheReadAheadOfEach(t *testing.T) {
	t.Parallel()
	var found []placed
	for i := range 3 {
		found = append(found, placed{nat: true, pk: midx.Pack{ID: "a"}, ne: npack.Entry{Offset: 100<<20 + uint64(i)*300<<10, Stored: 300 << 10}})
	}
	for i := range 10 {
		found = append(found, placed{nat: true, pk: midx.Pack{ID: "b"}, ne: npack.Entry{Offset: uint64(i) * 400 << 10, Stored: 300 << 10}})
	}
	for len(found) > 0 {
		n := nativeSlice(found, 128)
		byPack := map[string][]npack.Entry{}
		for _, p := range found[:n] {
			byPack[p.pk.ID] = append(byPack[p.pk.ID], p.ne)
		}
		for id, es := range byPack {
			if _, skipped := new(aheadBuf).planNative(id, es); skipped != 0 {
				t.Fatalf("a slice of %d entries leaves %d entries of file %s out of its read ahead", n, skipped, id)
			}
		}
		found = found[n:]
	}
}
