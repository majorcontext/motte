package npack

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"slices"
	"strconv"
	"unsafe"

	"github.com/klauspost/compress/zstd"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
)

var (
	encoder   = newEncoder()
	ErrKind   = errors.New("npack: unknown object kind")
	ErrClosed = errors.New("npack: the writer is closed")
	ErrSize   = errors.New("npack: the reader does not hold the stated number of bytes")
)

func newEncoder() *zstd.Encoder {
	e, _ := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderCRC(false),
		zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(ChunkSize))
	return e
}

type WriterOptions struct {
	Have       func(gitpack.SHA) bool
	Generation func(gitpack.SHA) uint32
	NoFilter   bool
	NoGraph    bool
	Plan       *Plan
}

const (
	CodecBytes = 10 << 20
	seenBytes  = 64
	writeSlack = 1 << 20

	graphCommitBytes = 512
	graphParentBytes = 256
	fuseAttempts     = 64
)

type Plan struct {
	entries, data, recipes, largest, commits, parents int64
}

func (p *Plan) Add(kind gitpack.Type, size int64) {
	if kind == gitpack.Commit {
		p.commits++
		p.parents += size / 48
	}
	p.data += size
	if size > ChunkSize {
		n := int64(chunkCount(uint64(size)))
		p.entries += n + 1
		p.recipes += 20 * n
		p.largest = max(p.largest, ChunkSize)
		return
	}
	p.entries++
	p.largest = max(p.largest, size)
}

func (p *Plan) Entries() int { return int(p.entries) }

func (p *Plan) FileBytes() int64 {
	fences := (p.entries + PageEntries - 1) / PageEntries
	return HeaderSize + p.data + p.recipes + p.entries*EntrySize + fences*FenceSize + fuseBound(int(p.entries)) + p.graphBytes() + TrailerSize
}

func (p *Plan) graphBytes() int64 {
	if p.commits == 0 {
		return 0
	}
	return graphHeader + (20+graphRecord+locationRow)*p.commits + 24*p.parents + 8 + 12 + 32
}

func (p *Plan) WriteBytes() int64 {
	e := p.entries
	slots := fuseSlots(int(e))
	fuse := 8*e + slots*(1+4+8) + 8*(slots+3*e) + 16*e + fuseBound(int(e))
	scratch := zstdBound(p.largest) + p.largest + p.recipes
	if p.recipes > 0 {
		scratch += ChunkSize
	}
	dir := (e+PageEntries-1)/PageEntries*FenceSize + PageEntries*EntrySize
	graph := p.commits*(graphCommitBytes+int64(unsafe.Sizeof(location{}))) + p.parents*graphParentBytes
	return p.FileBytes() + e*(int64(unsafe.Sizeof(Entry{}))+seenBytes) + fuse + scratch + dir + graph + writeSlack
}

func zstdBound(n int64) int64 { return n + n/128 + 1024 }

type Writer struct {
	w       io.Writer
	sum     hash.Hash
	idh     hash.Hash
	objh    hash.Hash
	hdr     []byte
	dig     []byte
	one     []byte
	chunk   []byte
	recipe  []byte
	z       []byte
	verify  []byte
	attempt int
	off     uint64
	entries []Entry
	seen    map[gitpack.SHA]struct{}
	have    func(gitpack.SHA) bool
	gen     func(gitpack.SHA) uint32
	commits []midx.Commit
	locs    []location
	omitted []gitpack.SHA
	filter  bool
	graph   bool
	err     error
	closed  bool
}

func NewWriter(w io.Writer, opt WriterOptions) *Writer {
	var plan Plan
	if opt.Plan != nil {
		plan = *opt.Plan
	}
	x := &Writer{w: w, sum: sha256.New(), idh: sha1.New(), objh: sha1.New(), hdr: make([]byte, 0, 32),
		dig: make([]byte, 0, sha1.Size), one: make([]byte, 1), entries: make([]Entry, 0, plan.entries),
		seen: make(map[gitpack.SHA]struct{}, plan.entries), z: make([]byte, 0, zstdBound(plan.largest)),
		verify: make([]byte, 0, plan.largest), recipe: make([]byte, 0, plan.recipes),
		commits: make([]midx.Commit, 0, plan.commits), locs: make([]location, 0, plan.commits), have: opt.Have, gen: opt.Generation,
		filter: !opt.NoFilter, graph: !opt.NoGraph, attempt: fuseAttempts}
	x.write(header())
	return x
}

func (w *Writer) write(b []byte) {
	if w.err != nil {
		return
	}
	if _, err := w.w.Write(b); err != nil {
		w.err = err
		return
	}
	w.sum.Write(b)
	w.off += uint64(len(b))
}

func (w *Writer) check(kind gitpack.Type, size int64) error {
	switch {
	case w.closed:
		return ErrClosed
	case kind < gitpack.Commit || kind > gitpack.Tag:
		return ErrKind
	case size < 0 || uint64(size) > MaxLogical:
		return gitpack.ErrTooLarge
	}
	return nil
}

func (w *Writer) Add(kind gitpack.Type, body []byte) (gitpack.SHA, error) {
	if err := w.check(kind, int64(len(body))); err != nil {
		return gitpack.SHA{}, err
	}
	if len(body) > ChunkSize {
		return w.AddReader(kind, int64(len(body)), bytes.NewReader(body))
	}
	oid := w.hash(kind, body)
	if _, ok := w.seen[oid]; ok {
		return oid, w.err
	}
	w.direct(oid, kind, body)
	if kind == gitpack.Commit && w.graph && w.err == nil {
		if c, ok := midx.ParseCommit(oid, body); ok && len(c.Parents) <= MaxParents {
			e := w.entries[len(w.entries)-1]
			l := location{off: e.Offset, stored: uint32(e.Stored), logical: uint32(e.Logical)}
			if e.Rep == Zstd {
				l.stored |= zstdBit
			}
			w.commits, w.locs = append(w.commits, c), append(w.locs, l)
		} else {
			w.omitted = append(w.omitted, oid)
		}
	}
	return oid, w.err
}

func (w *Writer) AddReader(kind gitpack.Type, size int64, r io.Reader) (gitpack.SHA, error) {
	if err := w.check(kind, size); err != nil {
		return gitpack.SHA{}, err
	}
	if size <= ChunkSize {
		body := make([]byte, size)
		if err := w.readExact(r, body, true); err != nil {
			return gitpack.SHA{}, err
		}
		return w.Add(kind, body)
	}
	h := w.objh
	h.Reset()
	h.Write(w.header(kind, size))
	n := chunkCount(uint64(size))
	if w.chunk == nil {
		w.chunk = make([]byte, ChunkSize)
	}
	recipe := slices.Grow(w.recipe[:0], int(20*n))
	for c := range n {
		chunk := w.chunk[:min(ChunkSize, uint64(size)-c*ChunkSize)]
		if err := w.readExact(r, chunk, c == n-1); err != nil {
			return gitpack.SHA{}, err
		}
		h.Write(chunk)
		cid := w.hash(gitpack.Blob, chunk)
		recipe = append(recipe, cid[:]...)
		if _, ok := w.seen[cid]; !ok && (c == 0 || w.have == nil || !w.have(cid)) {
			w.direct(cid, gitpack.Blob, chunk)
		}
	}
	w.recipe = recipe
	oid := gitpack.SHA(h.Sum(w.dig[:0]))
	if _, ok := w.seen[oid]; !ok {
		w.record(Entry{OID: oid, Logical: uint64(size), Kind: kind, Rep: Concat}, recipe)
		if kind == gitpack.Commit && w.graph && w.err == nil {
			w.omitted = append(w.omitted, oid)
		}
	}
	return oid, w.err
}

func (w *Writer) header(kind gitpack.Type, size int64) []byte {
	w.hdr = append(append(w.hdr[:0], kind.String()...), ' ')
	w.hdr = append(strconv.AppendInt(w.hdr, size, 10), 0)
	return w.hdr
}

func (w *Writer) hash(kind gitpack.Type, body []byte) gitpack.SHA {
	w.idh.Reset()
	w.idh.Write(w.header(kind, int64(len(body))))
	w.idh.Write(body)
	return gitpack.SHA(w.idh.Sum(w.dig[:0]))
}

func (w *Writer) readExact(r io.Reader, b []byte, last bool) error {
	for n := 0; n < len(b); {
		m, err := r.Read(b[n:])
		n += m
		switch {
		case err == nil:
		case !errors.Is(err, io.EOF):
			return err
		case n < len(b):
			return ErrSize
		default:
			return nil
		}
	}
	for last {
		m, err := r.Read(w.one)
		switch {
		case m > 0:
			return ErrSize
		case err == nil:
		case errors.Is(err, io.EOF):
			return nil
		default:
			return err
		}
	}
	return nil
}

func (w *Writer) direct(oid gitpack.SHA, kind gitpack.Type, body []byte) {
	e := Entry{OID: oid, Logical: uint64(len(body)), Kind: kind, Rep: Raw}
	z := encoder.EncodeAll(body, w.z[:0])
	w.z = z
	if saved := len(body) - len(z); saved >= 64 && saved >= len(body)/16 {
		back, err := decodeInto(z, uint64(len(body)), w.verify[:0])
		if cap(back) > cap(w.verify) {
			w.verify = back
		}
		if err != nil || w.hash(kind, back) != oid {
			w.err = errors.New("npack: a compressed record does not rebuild its object")
			return
		}
		e.Rep = Zstd
		w.record(e, z)
		return
	}
	w.record(e, body)
}

func (w *Writer) record(e Entry, stored []byte) {
	e.Offset, e.Stored, e.Sum = w.off, uint64(len(stored)), sum256(stored)
	w.write(stored)
	if w.err == nil {
		w.entries = append(w.entries, e)
		w.seen[e.OID] = struct{}{}
	}
}

func (w *Writer) Close() (Info, error) {
	if w.closed {
		return Info{}, ErrClosed
	}
	w.closed = true
	slices.SortFunc(w.entries, func(a, b Entry) int { return bytes.Compare(a.OID[:], b.OID[:]) })
	var graphOff, graphLen, filterOff, filterLen uint64
	if len(w.commits) > 0 {
		if region := buildGraphWith(w.commits, w.locs, w.omitted, w.gen); region != nil {
			graphOff, graphLen = w.off, uint64(len(region))
			w.write(region)
		}
	}
	if w.filter && len(w.entries) > 0 {
		keys := make([]uint64, 0, len(w.entries))
		for _, e := range w.entries {
			if k := fuseKey(e.OID); len(keys) == 0 || keys[len(keys)-1] != k {
				keys = append(keys, k)
			}
		}
		if region := buildFuse(keys, w.attempt); region != nil {
			filterOff, filterLen = w.off, uint64(len(region))
			w.write(region)
		}
	}
	dir := make([]byte, 0, (len(w.entries)+PageEntries-1)/PageEntries*FenceSize)
	buf := make([]byte, PageEntries*EntrySize)
	for p := range slices.Chunk(w.entries, PageEntries) {
		page := buf[:len(p)*EntrySize]
		for i := range p {
			p[i].put(page[i*EntrySize:])
		}
		f := fence{first: p[0].OID, off: w.off, count: uint32(len(p)), sum: sum256(page)}
		var fb [FenceSize]byte
		f.put(fb[:])
		dir = append(dir, fb[:]...)
		w.write(page)
	}
	t := trailer{dirOff: w.off, dirLen: uint64(len(dir)), objects: uint64(len(w.entries)), dirSum: sum256(dir),
		filterOff: filterOff, filterLen: filterLen, graphOff: graphOff, graphLen: graphLen}
	t.length = t.dirOff + t.dirLen + TrailerSize
	w.write(dir)
	tb := t.put()
	w.write(tb)
	if w.err != nil {
		return Info{}, w.err
	}
	info := Info{Length: int64(w.off), TrailerSHA256: sum256(tb), Objects: len(w.entries), FilterLen: int64(filterLen), GraphLen: int64(graphLen)}
	w.sum.Sum(info.SHA256[:0])
	return info, nil
}
