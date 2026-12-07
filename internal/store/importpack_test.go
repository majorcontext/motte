package store_test

import (
	"bytes"
	"compress/zlib"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"slices"
	"testing"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/store"
)

func entryOf(t gitpack.Type, data []byte, level int) []byte {
	var b bytes.Buffer
	size := len(data)
	c := byte(t)<<4 | byte(size&15)
	for size >>= 4; size > 0; size >>= 7 {
		b.WriteByte(c | 0x80)
		c = byte(size & 0x7f)
	}
	b.WriteByte(c)
	zw, _ := zlib.NewWriterLevel(&b, level)
	_, _ = zw.Write(data)
	_ = zw.Close()
	return b.Bytes()
}

// hiddenEntryPack is a pack whose index names two blobs and whose header counts two, while the second blob is an
// entry inside the stored zlib stream of the first. A sequential scan of the pack finds one entry.
func hiddenEntryPack() (id string, idx, pack []byte) {
	hidden := []byte("hidden blob")
	inner := entryOf(gitpack.Blob, hidden, zlib.DefaultCompression)
	outer := entryOf(gitpack.Blob, inner, zlib.NoCompression)
	var p bytes.Buffer
	p.WriteString("PACK")
	_ = binary.Write(&p, binary.BigEndian, uint32(2))
	_ = binary.Write(&p, binary.BigEndian, uint32(2))
	p.Write(outer)
	sum := sha1.Sum(p.Bytes())
	p.Write(sum[:])
	entries := []gitpack.IdxEntry{
		{Name: gitpack.Hash(gitpack.Blob, inner), Off: 12},
		{Name: gitpack.Hash(gitpack.Blob, hidden), Off: uint32(bytes.Index(p.Bytes(), inner))},
	}
	slices.SortFunc(entries, func(a, b gitpack.IdxEntry) int { return bytes.Compare(a.Name[:], b.Name[:]) })
	pk := sha256.Sum256(p.Bytes())
	return hex.EncodeToString(pk[:]), gitpack.BuildIdx(entries, sum), p.Bytes()
}

func TestAPackWhoseIndexPointsInsideAnotherEntryIsRefused(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	id, idx, pack := hiddenEntryPack()
	if err := w.svc.ImportPack(t.Context(), repo, id, idx, pack); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("ImportPack of a pack with an entry inside another entry = %v, want ErrInvalid", err)
	}
}

func TestAFailedCompactionStillMergesAndDeletesTheRetiredFiles(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for range 10 {
		w.push(2)
	}
	if err := w.svc.Maintain(t.Context(), repo); err != nil {
		t.Fatal(err)
	}
	id, idx, pack := hiddenEntryPack()
	if err := w.svc.PutPackUnchecked(t.Context(), repo, id, idx, pack); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		w.push(2)
	}
	w.pastGrace()
	before := w.svc.MaintStats()
	if err := w.svc.Maintain(t.Context(), repo); err == nil {
		t.Error("Maintain with a pack that cannot be compacted returned no error")
	}
	if got := w.svc.MaintStats(); got.Deleted == before.Deleted {
		t.Errorf("a compaction that fails stopped the deletion of the retired files: %+v", got)
	}
}
