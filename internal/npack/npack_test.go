package npack_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/npack"
)

type obj struct {
	kind gitpack.Type
	body []byte
}

func fixtures(t testing.TB) []obj {
	idx, err1 := os.ReadFile("testdata/odd.idx")
	data, err2 := os.ReadFile("testdata/odd.pack")
	if err := errors.Join(err1, err2); err != nil {
		t.Fatal(err)
	}
	p, err := gitpack.NewPack(idx, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	var out []obj
	for s := range p.Names() {
		k, b, err := p.Get(s)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, obj{k, b})
	}
	return out
}

func build(t testing.TB, objs []obj, opt npack.WriterOptions) (npack.Bytes, npack.Info) {
	var buf bytes.Buffer
	w := npack.NewWriter(&buf, opt)
	for _, o := range objs {
		if _, err := w.Add(o.kind, o.body); err != nil {
			t.Fatal(err)
		}
	}
	info, err := w.Close()
	if err != nil {
		t.Fatal(err)
	}
	return npack.Bytes(buf.Bytes()), info
}

func open(t testing.TB, src npack.Source, info npack.Info) *npack.Pack {
	p, err := npack.Open(t.Context(), src, info.TrailerSHA256, npack.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func synthetic() []obj {
	r := rand.New(rand.NewPCG(1, 2))
	noise := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(r.Uint32())
		}
		return b
	}
	var tree []byte
	for i := range 100000 {
		tree = append(fmt.Appendf(tree, "100644 f%06d\x00", i), noise(20)...)
	}
	big := append(noise(3<<19), bytes.Repeat([]byte("source line\n"), 1<<18)...)
	return []obj{
		{gitpack.Blob, nil},
		{gitpack.Blob, bytes.Repeat([]byte("ab"), 100)},
		{gitpack.Blob, noise(npack.ChunkSize)},
		{gitpack.Blob, bytes.Repeat([]byte("x"), npack.ChunkSize+1)},
		{gitpack.Blob, big},
		{gitpack.Tree, tree},
	}
}

func TestRoundTripKeepsExactObjects(t *testing.T) {
	t.Parallel()
	objs := append(fixtures(t), synthetic()...)
	b, info := build(t, objs, npack.WriterOptions{})
	if sum := npack.Bytes(b); info.Length != sum.Size() {
		t.Fatalf("length %d, file %d", info.Length, sum.Size())
	}
	l := npack.Layers{open(t, b, info)}
	var oids []gitpack.SHA
	for _, o := range objs {
		oid := gitpack.Hash(o.kind, o.body)
		oids = append(oids, oid)
		k, body, err := l.Object(t.Context(), oid, 1<<30)
		if err != nil || k != o.kind || !bytes.Equal(body, o.body) {
			t.Fatalf("object %s: kind %v, %d bytes, %v", oid, k, len(body), err)
		}
	}
	reps := map[npack.Rep]bool{}
	for _, oid := range oids {
		e, _, _ := l.Lookup(t.Context(), oid)
		reps[e.Rep] = true
	}
	if !reps[npack.Raw] || !reps[npack.Zstd] || !reps[npack.Concat] {
		t.Errorf("representations %v, want all three", reps)
	}
	if e, _, _ := l.Lookup(t.Context(), oids[len(oids)-1]); e.Rep != npack.Concat || e.Kind != gitpack.Tree {
		t.Errorf("large tree stored as %v of kind %v", e.Rep, e.Kind)
	}
	st, err := l.StatMany(t.Context(), append(oids, gitpack.SHA{0xff}))
	if err != nil {
		t.Fatal(err)
	}
	for i, o := range objs {
		if !st[i].Found || st[i].Kind != o.kind || st[i].Logical != int64(len(o.body)) {
			t.Errorf("stat %d: %+v", i, st[i])
		}
	}
	if st[len(objs)].Found {
		t.Error("an absent object was found")
	}
}

type counting struct {
	npack.Bytes
	reads, bytes atomic.Int64
}

func (c *counting) ReadRange(ctx context.Context, off, n int64) ([]byte, error) {
	c.reads.Add(1)
	c.bytes.Add(n)
	return c.Bytes.ReadRange(ctx, off, n)
}

func TestReadAtReadsOnlyTheIntersectingChunk(t *testing.T) {
	t.Parallel()
	big := synthetic()[4]
	b, info := build(t, []obj{big}, npack.WriterOptions{})
	c := &counting{Bytes: b}
	l := npack.Layers{open(t, c, info)}
	c.bytes.Store(0)
	off := int64(npack.ChunkSize + 12345)
	got, err := l.ReadAt(t.Context(), gitpack.Hash(big.kind, big.body), off, 4096)
	if err != nil || !bytes.Equal(got, big.body[off:off+4096]) {
		t.Fatalf("read at: %v", err)
	}
	if n := c.bytes.Load(); n > npack.ChunkSize+4*npack.PageEntries*npack.EntrySize {
		t.Errorf("read %d bytes for 4 KiB", n)
	}
}

func TestChunksResolveAcrossLayersAndAMissingChunkFails(t *testing.T) {
	t.Parallel()
	big := synthetic()[4]
	oid := gitpack.Hash(big.kind, big.body)
	b, info := build(t, []obj{big}, npack.WriterOptions{Have: func(gitpack.SHA) bool { return true }})
	newer := open(t, b, info)
	if _, _, err := (npack.Layers{newer}).Object(t.Context(), oid, 1<<30); !errors.Is(err, npack.ErrNotFound) {
		t.Fatalf("object with missing chunks: %v", err)
	}
	if got, err := (npack.Layers{newer}).ReadAt(t.Context(), oid, 0, 100); err != nil || !bytes.Equal(got, big.body[:100]) {
		t.Fatalf("the first chunk is not in the new file: %v", err)
	}
	ob, oinfo := build(t, []obj{big}, npack.WriterOptions{})
	if _, body, err := (npack.Layers{newer, open(t, ob, oinfo)}).Object(t.Context(), oid, 1<<30); err != nil ||
		!bytes.Equal(body, big.body) {
		t.Fatalf("object with chunks in an older layer: %v", err)
	}
}

func TestFilterSkipsFilesThatDoNotHoldTheObject(t *testing.T) {
	t.Parallel()
	var many []obj
	for i := range 5000 {
		many = append(many, obj{gitpack.Blob, fmt.Appendf(nil, "object %d", i)})
	}
	old := obj{gitpack.Blob, []byte("in the older file")}
	for _, opt := range []npack.WriterOptions{{}, {NoFilter: true}} {
		nb, ninfo := build(t, many, opt)
		ob, oinfo := build(t, []obj{old}, opt)
		c := &counting{Bytes: nb}
		l := npack.Layers{open(t, c, ninfo), open(t, ob, oinfo)}
		if _, body, err := l.Object(t.Context(), gitpack.Hash(old.kind, old.body), 1<<20); err != nil || !bytes.Equal(body, old.body) {
			t.Fatalf("object in the older file: %v", err)
		}
		before := c.reads.Load()
		sp, err := npack.Open(t.Context(), c, ninfo.TrailerSHA256, npack.Options{Pages: npack.NewPageCache(1)})
		if err != nil {
			t.Fatal(err)
		}
		var oids []gitpack.SHA
		for _, o := range many {
			oids = append(oids, gitpack.Hash(o.kind, o.body))
		}
		if _, err := (npack.Layers{sp}).StatMany(t.Context(), oids); err != nil {
			t.Fatal(err)
		}
		if reads, pages := c.reads.Load()-before, int64(len(many)+npack.PageEntries-1)/npack.PageEntries; reads > pages+3 {
			t.Errorf("StatMany with a small cache: %d reads for %d pages", reads, pages)
		}
		before = c.reads.Load()
		for i := range 200 {
			if _, _, err := l.Lookup(t.Context(), gitpack.Hash(gitpack.Blob, fmt.Appendf(nil, "absent %d", i))); !errors.Is(err, npack.ErrNotFound) {
				t.Fatalf("absent object: %v", err)
			}
		}
		if reads := c.reads.Load() - before; opt.NoFilter && reads < 20 || !opt.NoFilter && reads > 4 {
			t.Errorf("NoFilter %v: %d reads of the newer file for 200 absent objects", opt.NoFilter, reads)
		}
	}
}

type gated struct {
	npack.Bytes
	armed   atomic.Bool
	reads   atomic.Int64
	release chan struct{}
}

func (g *gated) ReadRange(ctx context.Context, off, n int64) ([]byte, error) {
	if g.armed.Load() {
		g.reads.Add(1)
		<-g.release
	}
	return g.Bytes.ReadRange(ctx, off, n)
}

func TestConcurrentFirstLookupsReadTheFilterOnce(t *testing.T) {
	t.Parallel()
	var objs []obj
	for i := range 300 {
		objs = append(objs, obj{gitpack.Blob, fmt.Appendf(nil, "object %d", i)})
	}
	b, info := build(t, objs, npack.WriterOptions{})
	synctest.Test(t, func(t *testing.T) {
		g := &gated{Bytes: b, release: make(chan struct{})}
		l := npack.Layers{open(t, g, info)}
		g.armed.Store(true)
		var wg sync.WaitGroup
		for i := range 16 {
			wg.Go(func() { _, _, _ = l.Lookup(t.Context(), gitpack.Hash(gitpack.Blob, fmt.Appendf(nil, "absent %d", i))) })
		}
		synctest.Wait()
		if n := g.reads.Load(); n != 1 {
			t.Errorf("16 first lookups made %d reads of the filter, want 1", n)
		}
		close(g.release)
		wg.Wait()
	})
}

type withLast struct {
	r   *bytes.Reader
	err error
}

func (w *withLast) Read(b []byte) (int, error) {
	n, err := w.r.Read(b)
	if w.r.Len() == 0 && n > 0 {
		return n, w.err
	}
	return n, err
}

type stutter struct {
	r    io.Reader
	idle bool
}

func (s *stutter) Read(b []byte) (int, error) {
	if s.idle = !s.idle; s.idle {
		return 0, nil
	}
	return s.r.Read(b)
}

func TestAddReaderStoresWhatAddStores(t *testing.T) {
	t.Parallel()
	big := synthetic()[4]
	want, winfo := build(t, []obj{big}, npack.WriterOptions{})
	var buf bytes.Buffer
	w := npack.NewWriter(&buf, npack.WriterOptions{})
	oid, err := w.AddReader(big.kind, int64(len(big.body)), bytes.NewReader(big.body))
	if err != nil || oid != gitpack.Hash(big.kind, big.body) {
		t.Fatalf("AddReader: %s, %v", oid, err)
	}
	for _, n := range []int64{int64(len(big.body)) + 1, int64(len(big.body)) - 1} {
		if _, err := w.AddReader(big.kind, n, &stutter{r: bytes.NewReader(big.body)}); err == nil {
			t.Errorf("AddReader of %d bytes from %d accepted", n, len(big.body))
		}
	}
	broken := errors.New("broken reader")
	for _, r := range []io.Reader{
		io.MultiReader(bytes.NewReader(big.body[:len(big.body)-1]), iotest.ErrReader(broken)),
		io.MultiReader(bytes.NewReader(big.body), iotest.ErrReader(broken)),
		&withLast{bytes.NewReader(big.body), broken},
	} {
		if _, err := w.AddReader(big.kind, int64(len(big.body)), r); !errors.Is(err, broken) || errors.Is(err, npack.ErrSize) {
			t.Errorf("AddReader from a failing reader: %v, want the read error", err)
		}
	}
	if info, err := w.Close(); err != nil || info.SHA256 != winfo.SHA256 || !bytes.Equal(buf.Bytes(), want) {
		t.Errorf("AddReader file differs from Add file: %v", err)
	}
}

func TestDamageIsRejectedOrHarmless(t *testing.T) {
	t.Parallel()
	objs := append(fixtures(t), obj{gitpack.Blob, bytes.Repeat([]byte("compressible "), 400)})
	good, info := build(t, objs, npack.WriterOptions{})
	check := func(name string, b []byte) {
		p, err := npack.Open(t.Context(), npack.Bytes(b), info.TrailerSHA256, npack.Options{})
		if err != nil {
			return
		}
		for _, o := range objs {
			k, body, err := npack.Layers{p}.Object(t.Context(), gitpack.Hash(o.kind, o.body), 1<<20)
			if err == nil && (k != o.kind || !bytes.Equal(body, o.body)) {
				t.Fatalf("%s: wrong bytes returned without an error", name)
			}
		}
	}
	for i := range good {
		b := bytes.Clone(good)
		b[i] ^= 0x01
		check(fmt.Sprintf("flip %d", i), b)
	}
	for cut := 1; cut < len(good); cut += 7 {
		if _, err := npack.Open(t.Context(), good[:len(good)-cut], info.TrailerSHA256, npack.Options{}); err == nil {
			t.Fatalf("a file cut by %d bytes opened", cut)
		}
	}
}

func FuzzOpen(f *testing.F) {
	objs := fixtures(f)
	good, _ := build(f, objs, npack.WriterOptions{})
	f.Add([]byte(good))
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) < npack.TrailerSize {
			return
		}
		p, err := npack.Open(context.Background(), npack.Bytes(b), sha(b[len(b)-npack.TrailerSize:]), npack.Options{})
		if err != nil {
			return
		}
		for _, o := range objs {
			_, _, _ = npack.Layers{p}.Object(context.Background(), gitpack.Hash(o.kind, o.body), 1<<24)
		}
	})
}

func sha(b []byte) [32]byte { return sha256.Sum256(b) }

func TestHeldBytesCountsWhatThePackKeeps(t *testing.T) {
	t.Parallel()
	b, info := build(t, synthetic(), npack.WriterOptions{})
	p := open(t, b, info)
	if err := p.LoadFilter(t.Context()); err != nil {
		t.Fatal(err)
	}
	f := p.FilterBytes()
	if f == 0 || f > 2*p.Count()+64 || p.HeldBytes() != p.DirectoryBytes()/npack.FenceSize*72+f {
		t.Errorf("held %d with a filter of %d bytes for %d objects and %d of directory", p.HeldBytes(), f, p.Count(), p.DirectoryBytes())
	}
}
