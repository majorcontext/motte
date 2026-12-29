package store

import (
	"encoding/binary"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerchunk"
)

func planned(from, to int) (out []layerchunk.Blob) {
	for i := from; i < to; i++ {
		var sha gitpack.SHA
		binary.BigEndian.PutUint32(sha[:], uint32(i))
		out = append(out, layerchunk.Blob{SHA: sha, Size: 1<<18 - chunkEntry})
	}
	return out
}

func oldOf(name string, blobs []layerchunk.Blob) oldChunk {
	return oldChunk{name: name, plain: int64(len(blobs)) << 18, blobs: blobs}
}

// A full chunk holds 256 of these blobs.
func TestAPlanKeepsOldChunksThatAreMostlyWantedAndPacksFragmentsAgain(t *testing.T) {
	t.Parallel()
	old := []oldChunk{oldOf("full", planned(0, 256)), oldOf("three quarters", append(planned(256, 448), planned(9000, 9064)...)), oldOf("less", append(planned(448, 600), planned(9100, 9204)...))}
	kept, packs := planChunks(planned(0, 1000), old)
	if len(kept) != 2 || kept[0].name != "full" || kept[1].name != "three quarters" || len(packs) != 3 || len(packs[0])+len(packs[1])+len(packs[2]) != 1000-448 {
		t.Errorf("plan keeps %d chunks and packs %d, want 2 and 3", len(kept), len(packs))
	}
	old = []oldChunk{oldOf("full", planned(0, 256))}
	for i := range 12 {
		old = append(old, oldOf("fragment", planned(256+i, 257+i)))
	}
	kept, packs = planChunks(planned(0, 300), old)
	blobs := 0
	for _, k := range kept {
		blobs += len(k.blobs)
	}
	for _, p := range packs {
		blobs += len(p)
	}
	if len(kept)+len(packs) > 4 || kept[0].name != "full" || blobs != 300 {
		t.Errorf("plan over 12 fragments = %d kept and %d new chunks with %d blobs, want at most 4 with 300", len(kept), len(packs), blobs)
	}
}
