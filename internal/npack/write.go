package npack

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"slices"

	"github.com/klauspost/compress/zstd"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/midx"
)

var (
	encoder, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderCRC(false),
		zstd.WithEncoderConcurrency(1))
	ErrKind   = errors.New("npack: unknown object kind")
	ErrClosed = errors.New("npack: the writer is closed")
	ErrSize   = errors.New("npack: the reader does not hold the stated number of bytes")
)

type WriterOptions struct {
	Have       func(gitpack.SHA) bool
	Generation func(gitpack.SHA) uint32
	NoFilter   bool
	NoGraph    bool
}

type Writer struct {
	w       io.Writer
	sum     hash.Hash
	off     uint64
	entries []Entry
	seen    map[gitpack.SHA]struct{}
	have    func(gitpack.SHA) bool
	gen     func(gitpack.SHA) uint32
	commits []midx.Commit
	filter  bool
	graph   bool
	err     error
	closed  bool
}

func NewWriter(w io.Writer, opt WriterOptions) *Writer {
	x := &Writer{w: w, sum: sha256.New(), seen: map[gitpack.SHA]struct{}{}, have: opt.Have, gen: opt.Generation,
		filter: !opt.NoFilter, graph: !opt.NoGraph}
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
	oid := gitpack.Hash(kind, body)
	if _, ok := w.seen[oid]; ok {
		return oid, w.err
	}
	w.direct(oid, kind, body)
	if kind == gitpack.Commit && w.graph && w.err == nil {
		if c, ok := midx.ParseCommit(oid, body); ok && len(c.Parents) <= MaxParents {
			w.commits = append(w.commits, c)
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
		if err := readExact(r, body, true); err != nil {
			return gitpack.SHA{}, err
		}
		return w.Add(kind, body)
	}
	h := sha1.New()
	fmt.Fprintf(h, "%s %d\x00", kind, size)
	n := chunkCount(uint64(size))
	recipe := make([]byte, 0, 20*n)
	buf := make([]byte, ChunkSize)
	for c := range n {
		chunk := buf[:min(ChunkSize, uint64(size)-c*ChunkSize)]
		if err := readExact(r, chunk, c == n-1); err != nil {
			return gitpack.SHA{}, err
		}
		h.Write(chunk)
		cid := gitpack.Hash(gitpack.Blob, chunk)
		recipe = append(recipe, cid[:]...)
		if _, ok := w.seen[cid]; !ok && (c == 0 || w.have == nil || !w.have(cid)) {
			w.direct(cid, gitpack.Blob, chunk)
		}
	}
	oid := gitpack.SHA(h.Sum(nil))
	if _, ok := w.seen[oid]; !ok {
		w.record(Entry{OID: oid, Logical: uint64(size), Kind: kind, Rep: Concat}, recipe)
	}
	return oid, w.err
}

func readExact(r io.Reader, b []byte, last bool) error {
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
		m, err := r.Read(make([]byte, 1))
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
	z := encoder.EncodeAll(body, nil)
	if saved := len(body) - len(z); saved >= 64 && saved >= len(body)/16 {
		back, err := decode(z, uint64(len(body)))
		if err != nil || gitpack.Hash(kind, back) != oid {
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
		if region := buildGraph(w.commits, w.gen); region != nil {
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
		region := buildFuse(keys)
		filterOff, filterLen = w.off, uint64(len(region))
		w.write(region)
	}
	var dir []byte
	for p := range slices.Chunk(w.entries, PageEntries) {
		page := make([]byte, len(p)*EntrySize)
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
	info := Info{Length: int64(w.off), TrailerSHA256: sum256(tb), Objects: len(w.entries)}
	copy(info.SHA256[:], w.sum.Sum(nil))
	return info, nil
}
