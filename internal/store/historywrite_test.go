package store_test

import (
	"bytes"
	"compress/zlib"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/adler32"
	"hash/crc32"
	"slices"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

type rawEntry struct {
	name gitpack.SHA
	typ  byte
	size int
	base *gitpack.SHA
	z    []byte
}

func deflated(data []byte) []byte {
	var b bytes.Buffer
	zw := zlib.NewWriter(&b)
	_, _ = zw.Write(data)
	_ = zw.Close()
	return b.Bytes()
}

// byteBlocks is a valid zlib stream that stores each byte of data in a block of its own, as an inefficient writer can.
func byteBlocks(data []byte) []byte {
	out := []byte{0x78, 0x01}
	for _, c := range data {
		out = append(out, 0, 1, 0, 0xfe, 0xff, c)
	}
	out = append(out, 1, 0, 0, 0xff, 0xff)
	return binary.BigEndian.AppendUint32(out, adler32.Checksum(data))
}

func whole(t gitpack.Type, data []byte, z []byte) rawEntry {
	return rawEntry{name: gitpack.Hash(t, data), typ: byte(t), size: len(data), z: z}
}

func importRaw(t *testing.T, w *world, entries []rawEntry) {
	t.Helper()
	var body bytes.Buffer
	var idx []gitpack.IdxEntry
	for _, e := range entries {
		start := body.Len()
		size := e.size
		c := e.typ<<4 | byte(size&15)
		for size >>= 4; size > 0; size >>= 7 {
			body.WriteByte(c | 0x80)
			c = byte(size & 0x7f)
		}
		body.WriteByte(c)
		if e.base != nil {
			body.Write(e.base[:])
		}
		body.Write(e.z)
		idx = append(idx, gitpack.IdxEntry{Name: e.name, CRC: crc32.ChecksumIEEE(body.Bytes()[start:]), Off: uint32(12 + start)})
	}
	pack := binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32([]byte("PACK"), 2), uint32(len(entries)))
	pack = append(pack, body.Bytes()...)
	sum := sha1.Sum(pack)
	pack = append(pack, sum[:]...)
	slices.SortFunc(idx, func(a, b gitpack.IdxEntry) int { return bytes.Compare(a.Name[:], b.Name[:]) })
	if err := w.svc.ImportPack(t.Context(), repo, fmt.Sprintf("%x", sha256.Sum256(pack)), gitpack.BuildIdx(idx, sum), pack); err != nil {
		t.Fatal(err)
	}
	w.svc.WaitKept()
}

// commitOf gives the entries of a tree of the files f0, f1 and so on with the blobs shas and of a root commit of that
// tree.
func commitOf(shas ...gitpack.SHA) (rawEntry, rawEntry) {
	var tree []byte
	for i, sha := range shas {
		tree = append(append(tree, fmt.Sprintf("100644 f%d\x00", i)...), sha[:]...)
	}
	c := []byte(fmt.Sprintf("tree %s\nauthor a <a@b> 1 +0000\ncommitter a <a@b> 1 +0000\n\nc\n", gitpack.Hash(gitpack.Tree, tree)))
	return whole(gitpack.Tree, tree, deflated(tree)), whole(gitpack.Commit, c, deflated(c))
}

func TestAHistoryPackWritesAnInefficientStreamOfAnImportedPackAgain(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	data, next := noise(7, 2000), noise(9, 20000)
	b, after := whole(gitpack.Blob, data, byteBlocks(data)), whole(gitpack.Blob, next, deflated(next))
	tree, c := commitOf(b.name, after.name)
	importRaw(t, w, []rawEntry{b, after, tree, c})
	h, packs, err := historyOf(t, w, store.DefaultHistoryLimits, c.name, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(packs) != 1 || int64(len(packs[0])) > h.Bytes+h.Bytes/64+32*4+32 {
		t.Errorf("an answer of %d object bytes has packs of %d bytes; a stream of %d bytes was copied as it is", h.Bytes, len(packs[0]), len(b.z))
	}
}

func TestAHistoryPackReadOfASmallDeltaOnALargeBaseTakesTheRestFromTheBudget(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	base := noise(8, 5<<20)
	b := whole(gitpack.Blob, base, deflated(base))
	small := base[:100]
	delta := binary.AppendUvarint(binary.AppendUvarint(nil, uint64(len(base))), uint64(len(small)))
	delta = append(delta, 0x80|0x10, byte(len(small)))
	d := rawEntry{name: gitpack.Hash(gitpack.Blob, small), typ: 7, size: len(delta), base: &b.name, z: deflated(delta)}
	tree, c := commitOf(d.name)
	importRaw(t, w, []rawEntry{b, d, tree, c})
	if _, _, err := historyOf(t, w, store.DefaultHistoryLimits, c.name, 1); err != nil {
		t.Fatalf("an answer whose delta base fits in the free budget: %v", err)
	}
	l := store.DefaultHistoryLimits
	l.Budget, l.PlanBytes = 40<<20, 2<<20
	if _, _, err := historyOf(t, w, l, c.name, 1); err == nil {
		t.Error("a read of a delta whose base passes the hold and the free budget took memory that no bound counts")
	}
}

func TestAHistoryPlanCountsThreeTimesTheBytesThatADeltaHoldsAtOnce(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	f0, f1 := []byte("zero\n"), []byte("one\n")
	b0, b1 := whole(gitpack.Blob, f0, deflated(f0)), whole(gitpack.Blob, f1, deflated(f1))
	full, _ := commitOf(b0.name, b1.name)
	data := append([]byte("100644 f0\x00"), b0.name[:]...)
	delta := binary.AppendUvarint(binary.AppendUvarint(nil, uint64(full.size)), uint64(len(data)))
	delta = append(delta, 0x80|0x10, byte(len(data)))
	tree := rawEntry{name: gitpack.Hash(gitpack.Tree, data), typ: 7, size: len(delta), base: &full.name, z: deflated(delta)}
	c := []byte(fmt.Sprintf("tree %s\nauthor a <a@b> 1 +0000\ncommitter a <a@b> 1 +0000\n\nc\n", tree.name))
	commit := whole(gitpack.Commit, c, deflated(c))
	importRaw(t, w, []rawEntry{b0, b1, full, tree, commit})
	if _, _, err := historyOf(t, w, store.DefaultHistoryLimits, commit.name, 1); err != nil {
		t.Fatalf("a plan that reads a tree stored as a delta: %v", err)
	}
	l := store.DefaultHistoryLimits
	l.PlanBytes = 40 << 20
	if _, _, err := historyOf(t, w, l, commit.name, 1); err != nil {
		t.Errorf("a plan of 40 MiB that reads a delta that holds a few hundred bytes at once got %v, want its answer", err)
	}
	l.PlanBytes = 1 << 10
	if _, _, err := historyOf(t, w, l, commit.name, 1); !errors.Is(err, store.ErrBusy) {
		t.Errorf("a plan of 1 KiB that reads a delta got %v, want busy", err)
	}
}

func TestAChargedReadOfADeltaCostsTheBucketReadsOfAPlainRead(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	base := noise(9, 6<<10)
	b := whole(gitpack.Blob, base, deflated(base))
	small := base[:200]
	delta := binary.AppendUvarint(binary.AppendUvarint(nil, uint64(len(base))), uint64(len(small)))
	delta = append(delta, 0x80|0x10, byte(len(small)))
	d := rawEntry{name: gitpack.Hash(gitpack.Blob, small), typ: 7, size: len(delta), base: &b.name, z: deflated(delta)}
	importRaw(t, w, []rawEntry{b, d})
	read := func(charged bool) (int64, int64) {
		svc := w.cold()
		rd, err := svc.Reader(t.Context(), repo)
		if err != nil {
			t.Fatal(err)
		}
		before := w.spy.reads.Load()
		var peak int64
		note := func(n int64) error { peak = max(peak, n); return nil }
		get := rd.GetSized
		if charged {
			get = rd.GetCharged
		}
		if _, got, err := get(t.Context(), d.name, note); err != nil || !bytes.Equal(got, small) {
			t.Fatalf("read of the delta: %d bytes, %v", len(got), err)
		}
		return w.spy.reads.Load() - before, peak
	}
	plain, plainPeak := read(false)
	charged, chargedPeak := read(true)
	if plain != charged {
		t.Errorf("a charged read took %d bucket reads, a plain read %d, want the same", charged, plain)
	}
	if plainPeak != gitpack.MaxObjectBytes || chargedPeak != int64(len(base)+len(delta)+len(small)) {
		t.Errorf("the peak charged is %d for a plain read and %d for a charged read, want the largest object and %d", plainPeak, chargedPeak, len(base)+len(delta)+len(small))
	}
}
