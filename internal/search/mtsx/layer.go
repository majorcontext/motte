package mtsx

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"strings"
)

const (
	Magic         = "MTSX"
	Version       = 1
	BlockEntries  = 256
	FooterSize    = 88
	MaxPath       = 4096
	MaxMeta       = 64 << 20
	MaxBlock      = 2 << 20
	MaxFile       = maxUniverse
	maxCount      = 1 << 24
	maxPostings   = 1<<32 - 1
	trigramSpace  = 1 << 24
	restartPeriod = 16
	flagUnsearch  = 1
	flagRefused   = 2
	minDocRecord  = 24
	minNameRecord = 2
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type Doc struct {
	Path       string
	Blob       [20]byte
	Size       uint64
	Unsearched bool
	Refused    bool
}

type Layer struct {
	Root     [20]byte
	Docs     []Doc
	Tombs    []string
	Postings map[uint32][]uint32
}

type Identity struct {
	Root     [20]byte
	Size     int64
	Checksum uint32
}

func corrupt(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrCorrupt, fmt.Sprintf(format, args...))
}

func appendName(dst []byte, prev, name string, i int) []byte {
	shared := 0
	if i%restartPeriod != 0 {
		for shared < len(prev) && shared < len(name) && prev[shared] == name[shared] {
			shared++
		}
	}
	dst = binary.AppendUvarint(dst, uint64(shared))
	dst = binary.AppendUvarint(dst, uint64(len(name)-shared))
	return append(dst, name[shared:]...)
}

func seal(b []byte, start int) []byte {
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b[start:], castagnoli))
}

func sortedPaths(ps []string, what string) error {
	for i, p := range ps {
		if len(p) == 0 || len(p) > MaxPath || (i > 0 && p <= ps[i-1]) {
			return fmt.Errorf("mtsx: %s %d path %q out of order or size", what, i, p)
		}
	}
	return nil
}

func appendBlocks(out []byte, names []string, fields func(dst []byte, i int) []byte) ([]byte, []uint64, []string, error) {
	base := len(out)
	offs := []uint64{0}
	var firsts []string
	for lo := 0; lo < len(names); lo += BlockEntries {
		start := len(out)
		out = binary.AppendUvarint(out, uint64(min(BlockEntries, len(names)-lo)))
		for i := lo; i < min(lo+BlockEntries, len(names)); i++ {
			prev := ""
			if i > lo {
				prev = names[i-1]
			}
			out = fields(appendName(out, prev, names[i], i-lo), i)
		}
		out = seal(out, start)
		if len(out)-start > MaxBlock {
			return nil, nil, nil, errors.New("mtsx: block too large")
		}
		offs = append(offs, uint64(len(out)-base))
		firsts = append(firsts, names[lo])
	}
	return out, offs, firsts, nil
}

func appendNames(dst []byte, names []string) []byte {
	for i, n := range names {
		prev := ""
		if i > 0 {
			prev = names[i-1]
		}
		dst = appendName(dst, prev, n, i)
	}
	return dst
}

func Encode(l *Layer) ([]byte, error) {
	if len(l.Docs) > maxCount || len(l.Tombs) > maxCount || len(l.Postings) > maxCount {
		return nil, errors.New("mtsx: layer too large")
	}
	paths := make([]string, len(l.Docs))
	for i, d := range l.Docs {
		paths[i] = d.Path
	}
	if err := sortedPaths(paths, "document"); err != nil {
		return nil, err
	}
	if err := sortedPaths(l.Tombs, "tombstone"); err != nil {
		return nil, err
	}
	keys := make([]uint32, 0, len(l.Postings))
	for k := range l.Postings {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var out []byte
	postOffs, cum := []uint64{0}, []uint32{0}
	for _, k := range keys {
		p := l.Postings[k]
		if k >= trigramSpace || len(p) == 0 || uint64(cum[len(cum)-1])+uint64(len(p)) > maxPostings {
			return nil, fmt.Errorf("mtsx: trigram %d with %d documents", k, len(p))
		}
		for i, d := range p {
			if int(d) >= len(l.Docs) || (i > 0 && d <= p[i-1]) {
				return nil, fmt.Errorf("mtsx: posting list of trigram %d out of order or range", k)
			}
		}
		start := len(out)
		out = seal(appendEF(out, p, uint64(len(l.Docs))), start)
		postOffs = append(postOffs, uint64(len(out)))
		cum = append(cum, cum[len(cum)-1]+uint32(len(p)))
	}
	postEnd := uint64(len(out))
	out, docOff, docFirst, err := appendBlocks(out, paths, func(dst []byte, i int) []byte {
		d := l.Docs[i]
		dst = binary.AppendUvarint(append(dst, d.Blob[:]...), d.Size)
		var f byte
		if d.Unsearched {
			f |= flagUnsearch
		}
		if d.Refused {
			f |= flagRefused
		}
		return append(dst, f)
	})
	if err != nil {
		return nil, err
	}
	docEnd := uint64(len(out))
	out, tombOff, tombFirst, err := appendBlocks(out, l.Tombs, func(dst []byte, _ int) []byte { return dst })
	if err != nil {
		return nil, err
	}
	tombEnd := uint64(len(out))
	meta := appendEF(nil, docOff, docEnd-postEnd+1)
	meta = appendEF(meta, tombOff, tombEnd-docEnd+1)
	meta = appendNames(meta, docFirst)
	meta = appendNames(meta, tombFirst)
	meta = appendEF(meta, keys, trigramSpace)
	meta = appendEF(meta, postOffs, postEnd+1)
	meta = appendEF(meta, cum, uint64(cum[len(cum)-1])+1)
	if len(meta) > MaxMeta || uint64(len(out)+len(meta)+FooterSize) > MaxFile {
		return nil, errors.New("mtsx: layer too large")
	}
	out = append(out, meta...)
	f := append([]byte(Magic), Version, 0, 0, 0)
	f = append(f, l.Root[:]...)
	for _, v := range []uint32{uint32(len(l.Docs)), uint32(len(l.Tombs)), uint32(len(keys))} {
		f = binary.LittleEndian.AppendUint32(f, v)
	}
	for _, v := range []uint64{uint64(cum[len(cum)-1]), postEnd, docEnd, tombEnd, uint64(len(out))} {
		f = binary.LittleEndian.AppendUint64(f, v)
	}
	f = binary.LittleEndian.AppendUint32(f, crc32.Checksum(meta, castagnoli))
	return append(out, seal(f, 0)...), nil
}

type Reader struct {
	r                        io.ReaderAt
	id                       Identity
	docs, tombs              int
	postEnd, docEnd, tombEnd uint64
	docOff, tombOff          []uint64
	docFirst, tombFirst      []string
	keys                     []uint32
	postOffs                 []uint64
	cum                      []uint32
}

func blocks(n int) int { return (n + BlockEntries - 1) / BlockEntries }

func readAt(r io.ReaderAt, off, n uint64) ([]byte, error) {
	b := make([]byte, n)
	if k, err := r.ReadAt(b, int64(off)); k != len(b) {
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("mtsx: read %d bytes at %d: %w", n, off, err)
	}
	return b, nil
}

func unseal(b []byte) ([]byte, error) {
	if len(b) < 4 || crc32.Checksum(b[:len(b)-4], castagnoli) != binary.LittleEndian.Uint32(b[len(b)-4:]) {
		return nil, corrupt("checksum")
	}
	return b[:len(b)-4], nil
}

func Open(r io.ReaderAt, size int64) (*Reader, error) { return OpenWithin(r, size, nil) }

func OpenWithin(r io.ReaderAt, size int64, charge func(bytes int64) error) (*Reader, error) {
	if charge == nil {
		charge = func(int64) error { return nil }
	}
	if size < FooterSize || size > MaxFile {
		return nil, corrupt("size %d", size)
	}
	raw, err := readAt(r, uint64(size)-FooterSize, FooterSize)
	if err != nil {
		return nil, err
	}
	f, err := unseal(raw)
	if err != nil {
		return nil, err
	}
	if string(f[:4]) != Magic || f[4] != Version || f[5]|f[6]|f[7] != 0 {
		return nil, corrupt("magic, version or reserved bytes")
	}
	x := &Reader{r: r, id: Identity{Size: size, Checksum: binary.LittleEndian.Uint32(raw[FooterSize-4:])}}
	copy(x.id.Root[:], f[8:28])
	x.docs = int(binary.LittleEndian.Uint32(f[28:]))
	x.tombs = int(binary.LittleEndian.Uint32(f[32:]))
	nkeys := int(binary.LittleEndian.Uint32(f[36:]))
	total := binary.LittleEndian.Uint64(f[40:])
	x.postEnd = binary.LittleEndian.Uint64(f[48:])
	x.docEnd = binary.LittleEndian.Uint64(f[56:])
	x.tombEnd = binary.LittleEndian.Uint64(f[64:])
	metaEnd := binary.LittleEndian.Uint64(f[72:])
	if x.docs > maxCount || x.tombs > maxCount || nkeys > maxCount || total > maxPostings || total < uint64(nkeys) ||
		x.postEnd > x.docEnd || x.docEnd > x.tombEnd || x.tombEnd > metaEnd ||
		metaEnd+FooterSize != uint64(size) || metaEnd-x.tombEnd > MaxMeta {
		return nil, corrupt("footer counts or offsets")
	}
	if err := charge(int64(metaEnd - x.tombEnd)); err != nil {
		return nil, err
	}
	meta, err := readAt(r, x.tombEnd, metaEnd-x.tombEnd)
	if err != nil {
		return nil, err
	}
	if crc32.Checksum(meta, castagnoli) != binary.LittleEndian.Uint32(f[80:]) {
		return nil, corrupt("metadata checksum")
	}
	need, err := x.footprint(meta, nkeys, total)
	if err != nil {
		return nil, err
	}
	if err := charge(need); err != nil {
		return nil, err
	}
	if err := x.parseMeta(meta, nkeys, total); err != nil {
		return nil, err
	}
	return x, nil
}

func takeEF[T uint32 | uint64](meta *[]byte, n int, u uint64) ([]T, error) {
	k := efLen(n, u)
	if k < 0 || k > len(*meta) {
		return nil, corrupt("metadata length")
	}
	v, err := decodeEF[T]((*meta)[:k], n, u)
	*meta = (*meta)[k:]
	return v, err
}

func (x *Reader) footprint(meta []byte, nkeys int, total uint64) (int64, error) {
	db, tb := blocks(x.docs), blocks(x.tombs)
	skip := efLen(db+1, x.docEnd-x.postEnd+1) + efLen(tb+1, x.tombEnd-x.docEnd+1)
	if skip < 0 || skip > len(meta) {
		return 0, corrupt("metadata length")
	}
	b := meta[skip:]
	var names int64
	for _, n := range []int{db, tb} {
		prev := 0
		for i := range n {
			shared, k := binary.Uvarint(b)
			if k <= 0 || shared > uint64(prev) || (i%restartPeriod == 0 && shared != 0) {
				return 0, corrupt("metadata names")
			}
			b = b[k:]
			rest, k := binary.Uvarint(b)
			if k <= 0 || rest > uint64(len(b)-k) || shared+rest > MaxPath || shared+rest == 0 {
				return 0, corrupt("metadata names")
			}
			b = b[k+int(rest):]
			prev = int(shared + rest)
			names += int64(prev) + 16
		}
	}
	return int64(db+tb+2)*8 + int64(nkeys)*4 + int64(nkeys+1)*12 + names, nil
}

func takeNames(meta *[]byte, n int) ([]string, error) {
	if n > len(*meta)/minNameRecord {
		return nil, corrupt("metadata names")
	}
	out := make([]string, 0, n)
	prev := ""
	var err error
	for i := range n {
		if prev, *meta, err = readName(*meta, prev, i); err != nil {
			return nil, err
		}
		out = append(out, prev)
	}
	return out, nil
}

func (x *Reader) parseMeta(meta []byte, nkeys int, total uint64) error {
	var err error
	if x.docOff, err = takeEF[uint64](&meta, blocks(x.docs)+1, x.docEnd-x.postEnd+1); err != nil {
		return err
	}
	if x.tombOff, err = takeEF[uint64](&meta, blocks(x.tombs)+1, x.tombEnd-x.docEnd+1); err != nil {
		return err
	}
	if x.docFirst, err = takeNames(&meta, blocks(x.docs)); err != nil {
		return err
	}
	if x.tombFirst, err = takeNames(&meta, blocks(x.tombs)); err != nil {
		return err
	}
	if x.keys, err = takeEF[uint32](&meta, nkeys, trigramSpace); err != nil {
		return err
	}
	if x.postOffs, err = takeEF[uint64](&meta, nkeys+1, x.postEnd+1); err != nil {
		return err
	}
	if x.cum, err = takeEF[uint32](&meta, nkeys+1, total+1); err != nil {
		return err
	}
	if len(meta) != 0 || x.docOff[0] != 0 || x.docOff[len(x.docOff)-1] != x.docEnd-x.postEnd ||
		x.tombOff[0] != 0 || x.tombOff[len(x.tombOff)-1] != x.tombEnd-x.docEnd ||
		x.postOffs[0] != 0 || x.postOffs[len(x.postOffs)-1] != x.postEnd ||
		x.cum[0] != 0 || uint64(x.cum[len(x.cum)-1]) != total {
		return corrupt("section bounds")
	}
	for i := range x.keys {
		c := x.cum[i+1] - x.cum[i]
		if uint64(c) > uint64(x.docs) {
			return corrupt("posting list %d count %d", i, c)
		}
		n := efLen(int(c), uint64(x.docs))
		if n < 0 || x.postOffs[i+1]-x.postOffs[i] != uint64(n)+4 {
			return corrupt("posting list %d size", i)
		}
	}
	return nil
}

func (x *Reader) Identity() Identity { return x.id }

func (x *Reader) Docs() int { return x.docs }

func (x *Reader) Tombs() int { return x.tombs }

func (x *Reader) DocBlocks() int { return len(x.docFirst) }

func (x *Reader) TombBlocks() int { return len(x.tombFirst) }

func (x *Reader) Trigrams() int { return len(x.keys) }

func (x *Reader) Lookup(tri uint32) (count, size int, ok bool) {
	i, ok := slices.BinarySearch(x.keys, tri)
	if !ok {
		return 0, 0, false
	}
	return int(x.cum[i+1] - x.cum[i]), int(x.postOffs[i+1] - x.postOffs[i]), true
}

func (x *Reader) Postings(tri uint32) ([]uint32, error) {
	i, ok := slices.BinarySearch(x.keys, tri)
	if !ok {
		return nil, nil
	}
	raw, err := readAt(x.r, x.postOffs[i], x.postOffs[i+1]-x.postOffs[i])
	if err != nil {
		return nil, err
	}
	b, err := unseal(raw)
	if err != nil {
		return nil, err
	}
	return decodeEF[uint32](b, int(x.cum[i+1]-x.cum[i]), uint64(x.docs))
}

func (x *Reader) block(base uint64, off []uint64, firsts []string, i, total int) ([]byte, int, string, string, error) {
	if i < 0 || i >= len(firsts) || off[i+1]-off[i] > MaxBlock {
		return nil, 0, "", "", corrupt("block %d", i)
	}
	raw, err := readAt(x.r, base+off[i], off[i+1]-off[i])
	if err != nil {
		return nil, 0, "", "", err
	}
	b, err := unseal(raw)
	if err != nil {
		return nil, 0, "", "", err
	}
	n, k := binary.Uvarint(b)
	if want := min(BlockEntries, total-i*BlockEntries); k <= 0 || n != uint64(want) {
		return nil, 0, "", "", corrupt("block %d count", i)
	}
	next := ""
	if i+1 < len(firsts) {
		next = firsts[i+1]
	}
	return b[k:], int(n), firsts[i], next, nil
}

func readName(b []byte, prev string, i int) (string, []byte, error) {
	shared, k := binary.Uvarint(b)
	if k <= 0 || shared > uint64(len(prev)) || (i%restartPeriod == 0 && shared != 0) {
		return "", nil, corrupt("name prefix")
	}
	b = b[k:]
	rest, k := binary.Uvarint(b)
	if k <= 0 || rest > uint64(len(b)-k) || shared+rest > MaxPath || shared+rest == 0 {
		return "", nil, corrupt("name length")
	}
	b = b[k:]
	var sb strings.Builder
	sb.WriteString(prev[:shared])
	sb.Write(b[:rest])
	name := sb.String()
	if i > 0 && name <= prev {
		return "", nil, corrupt("name order")
	}
	return name, b[rest:], nil
}

func bounded(name string, j, n int, first, next string) error {
	if (j == 0 && name != first) || (j == n-1 && next != "" && name >= next) {
		return corrupt("block bounds")
	}
	return nil
}

func (x *Reader) DocBlock(i int) ([]Doc, error) {
	b, n, first, next, err := x.block(x.postEnd, x.docOff, x.docFirst, i, x.docs)
	if err != nil {
		return nil, err
	}
	return parseDocs(b, n, first, next)
}

func parseDocs(b []byte, n int, first, next string) ([]Doc, error) {
	if n > len(b)/minDocRecord {
		return nil, corrupt("block count")
	}
	out := make([]Doc, 0, n)
	prev := ""
	var err error
	for j := range n {
		var d Doc
		if d.Path, b, err = readName(b, prev, j); err != nil {
			return nil, err
		}
		if err := bounded(d.Path, j, n, first, next); err != nil {
			return nil, err
		}
		if len(b) < 20 {
			return nil, corrupt("blob id")
		}
		copy(d.Blob[:], b)
		b = b[20:]
		size, k := binary.Uvarint(b)
		if k <= 0 || len(b) < k+1 || b[k]&^(flagUnsearch|flagRefused) != 0 {
			return nil, corrupt("document fields")
		}
		d.Size, d.Unsearched, d.Refused = size, b[k]&flagUnsearch != 0, b[k]&flagRefused != 0
		b = b[k+1:]
		out = append(out, d)
		prev = d.Path
	}
	if len(b) != 0 {
		return nil, corrupt("block tail")
	}
	return out, nil
}

func (x *Reader) TombBlock(i int) ([]string, error) {
	b, n, first, next, err := x.block(x.docEnd, x.tombOff, x.tombFirst, i, x.tombs)
	if err != nil {
		return nil, err
	}
	return parseTombs(b, n, first, next)
}

func parseTombs(b []byte, n int, first, next string) ([]string, error) {
	if n > len(b)/minNameRecord {
		return nil, corrupt("block count")
	}
	out := make([]string, 0, n)
	prev := ""
	var err error
	for j := range n {
		if prev, b, err = readName(b, prev, j); err != nil {
			return nil, err
		}
		if err := bounded(prev, j, n, first, next); err != nil {
			return nil, err
		}
		out = append(out, prev)
	}
	if len(b) != 0 {
		return nil, corrupt("block tail")
	}
	return out, nil
}
