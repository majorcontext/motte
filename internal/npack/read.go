package npack

import (
	"bytes"
	"context"
	"errors"
	"math"
	"sort"
	"sync/atomic"
	"unsafe"

	"github.com/klauspost/compress/zstd"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
)

const OpenRead = 32 << 10

var (
	decoder = newDecoder()
	packIDs atomic.Uint64
)

func newDecoder() *zstd.Decoder {
	d, _ := zstd.NewReader(nil, zstd.WithDecoderConcurrency(4), zstd.WithDecoderMaxMemory(ChunkSize),
		zstd.WithDecoderMaxWindow(ChunkSize))
	return d
}

type Source interface {
	ReadRange(ctx context.Context, off, n int64) ([]byte, error)
	Size() int64
}

type Bytes []byte

func (b Bytes) Size() int64 { return int64(len(b)) }

func (b Bytes) ReadRange(_ context.Context, off, n int64) ([]byte, error) {
	if off < 0 || n < 0 || off > int64(len(b)) || n > int64(len(b))-off {
		return nil, ErrCorrupt
	}
	return b[off : off+n], nil
}

type Options struct {
	Pages   *PageCache
	Reserve func(held int64) error
}

type Pack struct {
	id         uint64
	src        Source
	fences     []fence
	objects    uint64
	indexStart uint64
	recordEnd  uint64
	filterOff  uint64
	filterLen  uint64
	graphOff   uint64
	graphLen   uint64
	pages      *PageCache

	filter held[fuse]
	graph  held[Graph]
}

func Open(ctx context.Context, src Source, trailerSum [32]byte, opt Options) (*Pack, error) {
	size := src.Size()
	if size < HeaderSize+TrailerSize {
		return nil, ErrCorrupt
	}
	n := min(size, OpenRead)
	tail, err := read(ctx, src, size-n, n)
	if err != nil {
		return nil, err
	}
	tb := tail[n-TrailerSize:]
	if sum256(tb) != trailerSum {
		return nil, ErrCorrupt
	}
	t, err := parseTrailer(tb, uint64(size))
	if err != nil {
		return nil, err
	}
	if opt.Reserve != nil {
		if err := opt.Reserve(int64(t.dirLen/FenceSize)*int64(DecodedFenceBytes) + int64(t.filterLen)); err != nil {
			return nil, err
		}
	}
	var dir []byte
	if t.dirLen <= uint64(n-TrailerSize) {
		dir = tail[uint64(n-TrailerSize)-t.dirLen : n-TrailerSize]
	} else if dir, err = read(ctx, src, int64(t.dirOff), int64(t.dirLen)); err != nil {
		return nil, err
	}
	if sum256(dir) != t.dirSum {
		return nil, ErrCorrupt
	}
	p := &Pack{id: packIDs.Add(1), src: src, objects: t.objects, indexStart: t.dirOff, pages: opt.Pages}
	if p.pages == nil {
		p.pages = NewPageCache(0)
	}
	p.fences = make([]fence, t.dirLen/FenceSize)
	end, total := uint64(0), uint64(0)
	for i := range p.fences {
		f := parseFence(dir[i*FenceSize:])
		if f.count == 0 || f.count > PageEntries || i > 0 && bytes.Compare(p.fences[i-1].first[:], f.first[:]) >= 0 ||
			i == 0 && f.off < HeaderSize || i > 0 && f.off != end || f.off > t.dirOff ||
			uint64(f.count)*EntrySize > t.dirOff-f.off {
			return nil, ErrCorrupt
		}
		p.fences[i], end, total = f, f.off+uint64(f.count)*EntrySize, total+uint64(f.count)
	}
	if len(p.fences) > 0 {
		p.indexStart = p.fences[0].off
		if end != t.dirOff {
			return nil, ErrCorrupt
		}
	}
	p.filterOff, p.filterLen, p.graphOff, p.graphLen, p.recordEnd = t.filterOff, t.filterLen, t.graphOff, t.graphLen, p.indexStart
	if t.filterLen != 0 {
		p.recordEnd = t.filterOff
	}
	if total != t.objects || t.filterLen != 0 && t.filterOff+t.filterLen != p.indexStart ||
		t.graphLen != 0 && t.graphOff+t.graphLen != p.recordEnd {
		return nil, ErrCorrupt
	}
	if t.graphLen != 0 {
		p.recordEnd = t.graphOff
	}
	return p, nil
}

func read(ctx context.Context, src Source, off, n int64) ([]byte, error) {
	b, err := src.ReadRange(ctx, off, n)
	if err != nil {
		return nil, err
	}
	if int64(len(b)) != n {
		return nil, ErrCorrupt
	}
	return b, nil
}

func (p *Pack) Count() int { return int(p.objects) }

func (p *Pack) DirectoryBytes() int { return len(p.fences) * FenceSize }

func (p *Pack) Pages() int { return len(p.fences) }

// Page returns the entries of index page i, sorted by object ID, through the page cache.
func (p *Pack) Page(ctx context.Context, i int) ([]Entry, error) { return p.page(ctx, i) }

func (p *Pack) pageOf(oid gitpack.SHA) int {
	return sort.Search(len(p.fences), func(i int) bool { return bytes.Compare(p.fences[i].first[:], oid[:]) > 0 }) - 1
}

func (p *Pack) page(ctx context.Context, i int) ([]Entry, error) {
	if es, ok := p.pages.get(p.id, i); ok {
		return es, nil
	}
	f := p.fences[i]
	b, err := read(ctx, p.src, int64(f.off), int64(f.count)*EntrySize)
	if err != nil {
		return nil, err
	}
	if sum256(b) != f.sum {
		return nil, ErrCorrupt
	}
	es := make([]Entry, f.count)
	for j := range es {
		if es[j], err = parseEntry(b[j*EntrySize:], p.recordEnd); err != nil {
			return nil, err
		}
		if j > 0 && bytes.Compare(es[j-1].OID[:], es[j].OID[:]) >= 0 {
			return nil, ErrCorrupt
		}
	}
	if es[0].OID != f.first || i+1 < len(p.fences) && bytes.Compare(es[len(es)-1].OID[:], p.fences[i+1].first[:]) >= 0 {
		return nil, ErrCorrupt
	}
	p.pages.put(p.id, i, es)
	return es, nil
}

func (p *Pack) FilterBytes() int {
	if f := p.filter.peek(); f != nil {
		return cap(f.fp)
	}
	return 0
}

const DecodedFenceBytes = int(unsafe.Sizeof(fence{}))

func (p *Pack) HeldBytes() int {
	return len(p.fences)*DecodedFenceBytes + p.FilterBytes() + p.GraphBytes()
}

func (p *Pack) LoadFilter(ctx context.Context) error {
	_, err := p.mayHold(ctx, gitpack.SHA{})
	return err
}

func (p *Pack) MayHold(ctx context.Context, oid gitpack.SHA) (bool, error) {
	return p.mayHold(ctx, oid)
}

func (p *Pack) mayHold(ctx context.Context, oid gitpack.SHA) (bool, error) {
	if p.filterLen == 0 {
		return true, nil
	}
	f, err := p.filter.get(ctx, func(ctx context.Context) (*fuse, error) {
		b, err := read(ctx, p.src, int64(p.filterOff), int64(p.filterLen))
		if err != nil {
			return nil, err
		}
		return parseFuse(b)
	})
	if err != nil {
		return false, err
	}
	return f.contains(fuseKey(oid)), nil
}

func (p *Pack) Graph(ctx context.Context) (*Graph, error) {
	if p.graphLen == 0 {
		return nil, nil
	}
	return p.graph.get(ctx, func(ctx context.Context) (*Graph, error) {
		b, err := read(ctx, p.src, int64(p.graphOff), int64(p.graphLen))
		if err != nil {
			return nil, err
		}
		return parseGraph(b)
	})
}

func (p *Pack) GraphRegion() (off, n int64) { return int64(p.graphOff), int64(p.graphLen) }

func ParseGraph(b []byte) (*Graph, error) { return parseGraph(b) }

func (p *Pack) ParseGraph(b []byte) (*Graph, error) { return parseGraphIn(b, p.recordEnd) }

func (p *Pack) GraphBytes() int {
	if g := p.graph.peek(); g != nil {
		return g.Bytes()
	}
	return 0
}

func (p *Pack) Lookup(ctx context.Context, oid gitpack.SHA) (Entry, bool, error) {
	if ok, err := p.mayHold(ctx, oid); !ok || err != nil {
		return Entry{}, false, err
	}
	i := p.pageOf(oid)
	if i < 0 {
		return Entry{}, false, nil
	}
	es, err := p.page(ctx, i)
	if err != nil {
		return Entry{}, false, err
	}
	j, ok := sort.Find(len(es), func(j int) int { return bytes.Compare(oid[:], es[j].OID[:]) })
	if !ok {
		return Entry{}, false, nil
	}
	return es[j], true, nil
}

func (p *Pack) Record(ctx context.Context, e Entry) ([]byte, error) {
	if e.Located {
		return nil, ErrLocation
	}
	b := []byte{}
	if e.Stored > 0 {
		var err error
		if b, err = read(ctx, p.src, int64(e.Offset), int64(e.Stored)); err != nil {
			return nil, err
		}
	}
	if sum256(b) != e.Sum {
		return nil, ErrCorrupt
	}
	return b, nil
}

func DecodeRecord(e Entry, rec []byte) ([]byte, error) {
	if err := checkRecord(e, rec); err != nil {
		return nil, err
	}
	body := rec
	if e.Rep == Zstd {
		var err error
		if body, err = decode(rec, e.Logical); err != nil {
			return nil, err
		}
	} else if body == nil {
		body = []byte{}
	}
	if gitpack.Hash(e.Kind, body) != e.OID {
		return nil, ErrCorrupt
	}
	return body, nil
}

// DecodeRecordInto never writes past cap(dst), so that callers can decode records into disjoint slots of one buffer at
// once. The decoder's memory limit of ChunkSize bounds what a frame that decodes past cap(dst) allocates before it fails.
func DecodeRecordInto(e Entry, rec, dst []byte) ([]byte, error) {
	if err := checkRecord(e, rec); err != nil {
		return nil, err
	}
	if uint64(cap(dst)) < e.Logical || len(dst) != 0 {
		return nil, ErrCorrupt
	}
	body := dst[:e.Logical]
	if e.Rep == Zstd {
		out, err := decodeInto(rec, e.Logical, dst)
		if err != nil {
			return nil, err
		}
		if len(out) > 0 && &out[0] != &body[0] {
			return nil, ErrCorrupt
		}
	} else {
		copy(body, rec)
	}
	if gitpack.Hash(e.Kind, body) != e.OID {
		return nil, ErrCorrupt
	}
	return body, nil
}

func checkRecord(e Entry, rec []byte) error {
	if e.Located {
		return ErrLocation
	}
	if err := checkEntry(e, math.MaxUint64); err != nil || e.Rep != Raw && e.Rep != Zstd {
		return ErrCorrupt
	}
	if uint64(len(rec)) != e.Stored || sum256(rec) != e.Sum {
		return ErrCorrupt
	}
	return nil
}

func (p *Pack) Body(ctx context.Context, e Entry) ([]byte, error) { return p.body(ctx, e) }

func DecodeLocated(e Entry, rec []byte) ([]byte, error) {
	if !e.Located || e.Kind != gitpack.Commit || checkEntry(e, math.MaxUint64) != nil || uint64(len(rec)) != e.Stored {
		return nil, ErrLocation
	}
	body := rec
	if e.Rep == Zstd {
		var err error
		if body, err = decode(rec, e.Logical); err != nil {
			return nil, ErrLocation
		}
	}
	if gitpack.Hash(gitpack.Commit, body) != e.OID {
		return nil, ErrLocation
	}
	return body, nil
}

func (p *Pack) LocatedBody(ctx context.Context, e Entry) ([]byte, error) {
	if !e.Located || e.Stored == 0 || e.Stored > ChunkSize {
		return nil, ErrLocation
	}
	rec, err := read(ctx, p.src, int64(e.Offset), int64(e.Stored))
	if errors.Is(err, ErrCorrupt) {
		return nil, ErrLocation
	}
	if err != nil {
		return nil, err
	}
	return DecodeLocated(e, rec)
}

func (p *Pack) body(ctx context.Context, e Entry) ([]byte, error) {
	if e.Located {
		return nil, ErrLocation
	}
	if e.Rep != Raw && e.Rep != Zstd {
		return nil, ErrCorrupt
	}
	rec := []byte{}
	if e.Stored > 0 {
		var err error
		if rec, err = read(ctx, p.src, int64(e.Offset), int64(e.Stored)); err != nil {
			return nil, err
		}
	}
	return DecodeRecord(e, rec)
}

func decode(rec []byte, logical uint64) ([]byte, error) {
	return decodeInto(rec, logical, make([]byte, 0, logical))
}

func decodeInto(rec []byte, logical uint64, dst []byte) ([]byte, error) {
	var h zstd.Header
	if err := h.Decode(rec); err != nil || h.Skippable || h.DictionaryID != 0 || h.HasFCS && h.FrameContentSize != logical ||
		logical > ChunkSize || frameEnd(rec, h) != len(rec) {
		return nil, ErrCorrupt
	}
	out, err := decoder.DecodeAll(rec, dst)
	if err != nil || uint64(len(out)) != logical {
		return nil, ErrCorrupt
	}
	return out, nil
}

func frameEnd(rec []byte, h zstd.Header) int {
	at := h.HeaderSize
	for {
		if at+3 > len(rec) {
			return -1
		}
		bh := int(rec[at]) | int(rec[at+1])<<8 | int(rec[at+2])<<16
		at += 3
		switch bh >> 1 & 3 {
		case 0, 2:
			at += bh >> 3
		case 1:
			at++
		default:
			return -1
		}
		if bh&1 == 1 {
			break
		}
	}
	if h.HasCheckSum {
		at += 4
	}
	return at
}

// CheckGraphCoverage checks that every commit of a file whose graph lists its omitted commits is in the graph or on
// the list, and in only one: a walk skips a file for a commit that is in neither. A file that makes no such claim
// passes.
func (p *Pack) CheckGraphCoverage(ctx context.Context) error {
	if p.graphLen == 0 {
		return nil
	}
	b, err := read(ctx, p.src, int64(p.graphOff), int64(p.graphLen))
	if err != nil {
		return err
	}
	g, err := parseGraphIn(b, p.recordEnd)
	switch {
	case err != nil:
		return err
	case g.omitBad:
		return ErrCoverage
	case !g.omitOK:
		return nil
	}
	commits := 0
	for i := range p.fences {
		if err := ctx.Err(); err != nil {
			return err
		}
		es, err := p.page(ctx, i)
		if err != nil {
			return err
		}
		for _, e := range es {
			if e.Kind != gitpack.Commit {
				continue
			}
			commits++
			if _, in := g.find(midx.SHA(e.OID)); in == g.Omitted(e.OID) {
				return ErrCoverage
			}
		}
	}
	if commits != g.n+len(g.omit)/20 {
		return ErrCoverage
	}
	return nil
}
