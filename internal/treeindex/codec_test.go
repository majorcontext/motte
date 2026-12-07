package treeindex

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/majorcontext/motte/internal/gitpack"
)

type builder struct {
	trees []Tree
	r     *rand.Rand
}

func (b *builder) file(name string, mode uint32) Entry {
	var id gitpack.SHA
	for i := range id {
		id[i] = byte(b.r.Uint32())
	}
	return Entry{Name: name, Mode: mode, ID: id, Size: int64(b.r.IntN(5000))}
}

func (b *builder) dir(name string, es []Entry) Entry {
	id := gitpack.Hash(gitpack.Tree, TreeBytes(es))
	b.trees = append(b.trees, Tree{ID: id, Entries: es})
	return Entry{Name: name, Mode: 0o40000, ID: id}
}

func (b *builder) random(depth int) []Entry {
	var es []Entry
	for i := range 1 + b.r.IntN(40) {
		es = append(es, b.file(fmt.Sprintf("f%d.%s", i, []string{"js", "go", "md"}[b.r.IntN(3)]), []uint32{0o100644, 0o100755, 0o120000, 0o160000}[b.r.IntN(4)]))
	}
	if depth < 4 {
		for i := range b.r.IntN(5) {
			es = append(es, b.dir(fmt.Sprintf("d%d", i), b.random(depth+1)))
		}
	}
	return es
}

func TestTheIndexRoundTripsAndVerifiesAgainstTheRootTreeInTheOrderOfATree(t *testing.T) {
	t.Parallel()
	for seed := range uint64(8) {
		b := &builder{r: rand.New(rand.NewPCG(seed, 1))}
		es := b.random(0)
		es = append(es, b.file("a.b", 0o100644), b.file("a-", 0o100644), b.dir("a", []Entry{b.file("x", 0o100644)}), b.file("a0", 0o100644), b.file("odd", 0o100664))
		root := b.dir("", es)
		obj, err := Encode(root.ID, b.trees, time.Unix(5, 0))
		if err != nil {
			t.Fatal(err)
		}
		ix, err := Open(obj)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ix.Trees(root.ID, nil)
		if err != nil || len(got) != len(b.trees) {
			t.Fatalf("seed %d: %d trees, %v, want %d", seed, len(got), err, len(b.trees))
		}
		want := map[gitpack.SHA]Tree{}
		for _, tr := range b.trees {
			want[tr.ID] = tr
		}
		for _, tr := range got {
			w := want[tr.ID]
			gitOrder(w.Entries)
			if !slices.Equal(tr.Entries, w.Entries) {
				t.Fatalf("seed %d: tree %s differs in order or content", seed, tr.ID)
			}
		}
		e, ok, err := ix.Lookup([]string{"a", "x"})
		if err != nil || !ok || e.Size != want[root.ID].Entries[0].Size && e.Name != "x" {
			t.Fatalf("lookup a/x = %+v, %v, %v", e, ok, err)
		}
		if e, ok, _ := ix.Lookup([]string{"odd"}); !ok || e.Mode != 0o100664 {
			t.Fatalf("odd mode = %o, %v", e.Mode, ok)
		}
		list, ok, err := ix.ReadDir(nil)
		if err != nil || !ok || len(list) != len(es) || !slices.IsSortedFunc(list, func(a, b Entry) int { return strings.Compare(a.Name, b.Name) }) {
			t.Fatalf("root listing has %d entries, %v, %v", len(list), ok, err)
		}
		if _, ok, _ := ix.Lookup([]string{"a", "x", "y"}); ok {
			t.Fatal("a path below a file was found")
		}
	}
}

func TestTheGitOrderPutsADirectoryAfterTheNamesThatSortBelowItsNameAndASlash(t *testing.T) {
	t.Parallel()
	es := []Entry{{Name: "a0", Mode: 0o100644}, {Name: "a", Mode: 0o40000}, {Name: "a.b", Mode: 0o100644}, {Name: "a-", Mode: 0o100644}, {Name: "a", Mode: 0o40000}}[:4]
	gitOrder(es)
	var got []string
	for _, e := range es {
		got = append(got, e.Name)
	}
	if want := []string{"a-", "a.b", "a", "a0"}; !slices.Equal(got, want) {
		t.Fatalf("order %v, want %v", got, want)
	}
}

func TestADamagedOrUnknownIndexIsRefusedAndNeverPanics(t *testing.T) {
	t.Parallel()
	b := &builder{r: rand.New(rand.NewPCG(3, 3))}
	root := b.dir("", b.random(0))
	obj, err := Encode(root.ID, b.trees, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	versioned := slices.Clone(obj)
	versioned[4] = 9
	if _, err := Open(versioned); err != ErrVersion {
		t.Fatalf("version 9: %v, want ErrVersion", err)
	}
	if _, err := Open(obj[:len(obj)-1]); err == nil {
		t.Fatal("a cut index was opened")
	}
	cix, _ := Open(obj)
	clean, _ := cix.Trees(root.ID, nil)
	r := rand.New(rand.NewPCG(9, 9))
	for range 300 {
		bad := slices.Clone(obj)
		bad[HeaderLen+r.IntN(len(bad)-HeaderLen)] ^= byte(1 + r.IntN(255))
		if ix, err := Open(bad); err == nil {
			if got, err := ix.Trees(root.ID, nil); err == nil && !slices.EqualFunc(got, clean, func(a, b Tree) bool { return a.ID == b.ID && slices.Equal(a.Entries, b.Entries) }) {
				t.Fatal("a changed index passed the check of the root tree with other content")
			}
		}
	}
	other := gitpack.Hash(gitpack.Tree, []byte("x"))
	if ix, _ := Open(obj); ix != nil {
		if _, err := ix.Trees(other, nil); err == nil {
			t.Fatal("an index passed for another root")
		}
	}
}

func TestAnIndexOfASharedSubtreeThatExpandsPastTheEntryBoundIsRefused(t *testing.T) {
	t.Parallel()
	b := &builder{r: rand.New(rand.NewPCG(5, 5))}
	leaf := b.dir("leaf", []Entry{b.file("x", 0o100644)})
	cur := leaf
	for range 24 {
		cur = b.dir("d", []Entry{{Name: "a", Mode: 0o40000, ID: cur.ID}, {Name: "b", Mode: 0o40000, ID: cur.ID}})
	}
	if _, err := Encode(cur.ID, b.trees, time.Unix(1, 0)); err != ErrTooBig {
		t.Fatalf("a tree that expands to 2^24 paths: %v, want ErrTooBig before any block is built", err)
	}
}

func TestAMalformedBlockOrBitvectorIsRefusedWithoutHanging(t *testing.T) {
	t.Parallel()
	b := &builder{r: rand.New(rand.NewPCG(8, 8))}
	es := []Entry{b.file("a", 0o100644), b.file("b", 0o100664), b.file("c", 0o100644)}
	raw := encodeBlock(es)
	plain := encodeBlock(es[:1])
	cut := slices.Clone(plain[:len(plain)-1])
	for _, tail := range [][]byte{{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}, {0x01, 0x07, 0x00}} {
		bad := append(slices.Clone(cut), tail...)
		if _, err := readBlock(zenc.EncodeAll(bad, nil), nil); err == nil {
			t.Fatalf("a block with the odd table % x was read", tail)
		}
	}
	r := rand.New(rand.NewPCG(2, 2))
	for range 2000 {
		bad := slices.Clone(raw)
		for range 1 + r.IntN(3) {
			bad[r.IntN(len(bad))] = byte(r.IntN(256))
		}
		if blk, err := readBlock(zenc.EncodeAll(bad, nil), nil); err == nil {
			func() {
				defer func() { _ = recover() }()
				blk.entries(0, blk.n)
			}()
		}
	}
	root := b.dir("", []Entry{b.dir("d", []Entry{b.file("x", 0o100644)}), b.file("f", 0o100644)})
	obj, err := Encode(root.ID, b.trees, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	ix, err := Open(obj)
	if err != nil {
		t.Fatal(err)
	}
	ix.isDir.w[0] ^= 1
	if _, err := ix.Trees(root.ID, nil); err == nil {
		t.Fatal("an index whose directory bit was cleared passed the check")
	}
}

func TestTheNamesOfASmallIndexAreCountedBeforeTheyAreMade(t *testing.T) {
	b := &builder{r: rand.New(rand.NewPCG(7, 7))}
	long := strings.Repeat("p", 60000)
	var es []Entry
	for i := range 256 {
		es = append(es, b.file(fmt.Sprintf("%s%04d", long, i), 0o100644))
	}
	root := b.dir("", es)
	obj, err := Encode(root.ID, b.trees, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	if len(obj) > 16<<10 {
		t.Fatalf("the index is %d bytes, want a small one that expands to 15 MB of names", len(obj))
	}
	ix, err := Open(obj)
	if err != nil {
		t.Fatal(err)
	}
	var asked int64
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err = ix.Trees(root.ID, func(names int64) error {
		asked = max(asked, names)
		if names < 15_000_000 {
			return nil
		}
		return errors.New("no memory")
	})
	runtime.ReadMemStats(&after)
	if err == nil || asked < 15_000_000 {
		t.Fatalf("Trees = %v after it was asked to charge %d bytes, want a refusal for the 15 MB of names", err, asked)
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 4<<20 {
		t.Fatalf("a refused decode allocated %d bytes, want the names not to be made", got)
	}
	if _, err := ix.Trees(root.ID, nil); err != nil {
		t.Fatalf("the same index under the bound: %v", err)
	}
}

func TestBlocksThatOverlapAreRefusedBeforeTheirEntriesAreMade(t *testing.T) {
	t.Parallel()
	b := &builder{r: rand.New(rand.NewPCG(9, 1))}
	var es []Entry
	for i := range 600 {
		es = append(es, b.file(fmt.Sprintf("f%04d", i), 0o100644))
	}
	root := b.dir("", es)
	obj, err := Encode(root.ID, b.trees, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	ix, err := Open(obj)
	if err != nil {
		t.Fatal(err)
	}
	if len(ix.bstart) < 3 {
		t.Fatalf("%d blocks, want a directory in several", len(ix.bstart))
	}
	ix.bstart[1]--
	if _, err := ix.Trees(root.ID, nil); err == nil {
		t.Fatal("blocks that overlap passed")
	}
	if _, ok, err := ix.ReadDir(nil); ok || err == nil {
		t.Fatalf("ReadDir over overlapping blocks = %v, %v", ok, err)
	}
}

func TestTheTreeByteBoundCountsTheEntriesAsWellAsTheNames(t *testing.T) {
	t.Parallel()
	b := &builder{r: rand.New(rand.NewPCG(4, 4))}
	const n = 400
	l := (MaxTreeBytes - 100) / n
	var es []Entry
	for i := range n {
		es = append(es, b.file(fmt.Sprintf("%0*d", l, i), 0o100644))
	}
	if int64(n*l) >= MaxTreeBytes || int64(n*l)+29*n <= MaxTreeBytes {
		t.Fatalf("the names are %d bytes: the fixture must be under the bound with the names alone and over it with the entries", n*l)
	}
	root := b.dir("", es)
	obj, err := Encode(root.ID, b.trees, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	ix, err := Open(obj)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := ix.ReadDir(nil); ok || err == nil {
		t.Fatalf("ReadDir of a directory over the bound = %v, %v", ok, err)
	}
	if _, err := ix.Trees(root.ID, nil); err != ErrTooBig {
		t.Fatalf("Trees = %v, want ErrTooBig", err)
	}
}

func TestADirectoryTableThatSkipsEntriesAndALookupOverTheBoundAreRefused(t *testing.T) {
	t.Parallel()
	b := &builder{r: rand.New(rand.NewPCG(6, 6))}
	var es []Entry
	for i := range 256 {
		es = append(es, b.file(fmt.Sprintf("%0100000d", i), 0o100644))
	}
	root := b.dir("", es)
	obj, err := Encode(root.ID, b.trees, time.Unix(1, 0))
	if err != nil {
		t.Fatal(err)
	}
	ix, err := Open(obj)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := ix.Lookup([]string{es[7].Name}); ok || err == nil {
		t.Fatalf("a lookup in a range of 25 MB of names = %v, %v, want a refusal", ok, err)
	}
	ix.dirOff = NewEF([]uint32{1, 256}, 256)
	ix.ndirs = 1
	if ix.checkDirs() == nil {
		t.Fatal("directory offsets that start at the second entry passed")
	}
}

func TestTheSizeOfABlockIsChargedBeforeItIsDecompressed(t *testing.T) {
	t.Parallel()
	big := zenc.EncodeAll(make([]byte, 6<<20), nil)
	var asked int64
	if _, err := readBlock(big, func(raw int64) error { asked = raw; return errors.New("no memory") }); err == nil || asked != 8<<20+frameSlack {
		t.Fatalf("readBlock = %v after it was asked to charge %d bytes, want a refusal for 6 MiB before any decompression", err, asked)
	}
	if _, err := readBlock(zenc.EncodeAll(make([]byte, 9<<20), nil), nil); err == nil {
		t.Fatal("a block of 9 MiB after decompression was read")
	}
}

func TestABlockOfMoreThanOneFrameIsRefusedBeforeItIsDecompressed(t *testing.T) {
	t.Parallel()
	first := zenc.EncodeAll(make([]byte, 2000), nil)
	var h zstd.Header
	if err := h.Decode(first); err != nil || !h.HasFCS {
		t.Fatalf("the first frame must state its size: %v", err)
	}
	var asked int64
	for _, tail := range [][]byte{zenc.EncodeAll(make([]byte, 6<<20), nil), zenc.EncodeAll([]byte{1}, nil)} {
		asked = 0
		if _, err := readBlock(append(slices.Clone(first), tail...), func(n int64) error { asked = n; return nil }); err == nil || asked != 0 {
			t.Fatalf("two frames: %v after a charge of %d bytes, want a refusal before any charge", err, asked)
		}
	}
	if _, err := readBlock(first, func(n int64) error { asked = n; return nil }); err == nil || asked != 64<<10+frameSlack {
		t.Fatalf("one frame of 2000 bytes: %v with a charge of %d, want the 64 KiB class with its slack", err, asked)
	}
}
