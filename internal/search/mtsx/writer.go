package mtsx

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"sync"
)

const (
	runBuffer   = 64 << 10
	copyBuffer  = 32 << 10
	MaxRuns     = 32
	keyOverhead = 64
	runEnd      = keySpace
)

var errAborted = errors.New("mtsx: writer aborted")

type ScratchFile interface {
	io.Writer
	Close() error
	Cancel()
}

type Scratch interface {
	Create(name string) (ScratchFile, error)
	Open(name string) (io.ReadCloser, error)
}

type Writer struct {
	root     [20]byte
	scratch  Scratch
	charge   func(int64) error
	held     int64
	runBytes int64
	runLimit int64
	docs     *blockWriter
	tombs    *blockWriter
	run      map[uint32][]uint32
	runs     []string
	open     map[ScratchFile]bool
	keyLimit int
	total    uint64
	err      error
}

type blockWriter struct {
	f       ScratchFile
	name    string
	buf     []byte
	n, all  int
	prev    string
	offs    growable[uint64]
	firsts  growable[string]
	written uint64
}

func NewWriter(root [20]byte, scratch Scratch, charge func(int64) error, runLimit int64) (*Writer, error) {
	if charge == nil {
		charge = func(int64) error { return nil }
	}
	w := &Writer{root: root, scratch: scratch, charge: charge, runLimit: max(runLimit, 4<<10), run: map[uint32][]uint32{}, open: map[ScratchFile]bool{}, keyLimit: maxCount}
	if err := w.reserve(2*MaxBlock + copyBuffer); err != nil {
		return nil, err
	}
	var err error
	if w.docs, err = w.blocks("docs"); err == nil {
		w.tombs, err = w.blocks("tombs")
	}
	if err != nil {
		w.fail(err)
		w.Abort()
		return nil, err
	}
	return w, nil
}

func (w *Writer) reserve(n int64) error {
	if err := w.charge(n); err != nil {
		return err
	}
	w.held += n
	return nil
}

func (w *Writer) release(n int64) {
	if n > 0 {
		w.held -= n
		_ = w.charge(-n)
	}
}

func (w *Writer) create(name string) (ScratchFile, error) {
	f, err := w.scratch.Create(name)
	if err != nil {
		return nil, err
	}
	w.open[f] = true
	return f, nil
}

func (w *Writer) commit(f ScratchFile) error {
	if err := f.Close(); err != nil {
		return err
	}
	delete(w.open, f)
	return nil
}

func (w *Writer) blocks(name string) (*blockWriter, error) {
	f, err := w.create(name)
	if err != nil {
		return nil, err
	}
	b := &blockWriter{f: f, name: name, buf: make([]byte, 0, MaxBlock), offs: growable[uint64]{w: w}, firsts: growable[string]{w: w}}
	return b, b.offs.add(0, 8)
}

func (w *Writer) fail(err error) error {
	if w.err == nil {
		w.err = err
	}
	return w.err
}

func (w *Writer) Abort() {
	w.fail(errAborted)
	for f := range w.open {
		f.Cancel()
	}
	w.open = map[ScratchFile]bool{}
	w.run, w.docs, w.tombs = nil, nil, nil
	w.release(w.held)
}

func (b *blockWriter) add(w *Writer, name string, fields []byte) error {
	if len(name) == 0 || len(name) > MaxPath || (b.all > 0 && name <= b.prev) {
		return fmt.Errorf("mtsx: path %q out of order or size", name)
	}
	if b.all >= maxCount {
		return errors.New("mtsx: layer too large")
	}
	if b.n == BlockEntries {
		if err := b.flush(); err != nil {
			return err
		}
	}
	prev := b.prev
	if b.n == 0 {
		if err := w.reserve(int64(len(name))); err != nil {
			return err
		}
		if err := b.firsts.add(name, 16); err != nil {
			return err
		}
		b.buf = b.buf[:0]
		prev = ""
	}
	if len(b.buf)+len(name)+len(fields)+3*binary.MaxVarintLen64+4 > MaxBlock {
		return errors.New("mtsx: block too large")
	}
	b.buf = append(appendName(b.buf, prev, name, b.n), fields...)
	b.n++
	b.all++
	b.prev = name
	return nil
}

func (b *blockWriter) flush() error {
	if b.n == 0 {
		return nil
	}
	var head [binary.MaxVarintLen64]byte
	count := binary.PutUvarint(head[:], uint64(b.n))
	sum := crc32.Update(crc32.Checksum(head[:count], castagnoli), castagnoli, b.buf)
	var tail [4]byte
	binary.LittleEndian.PutUint32(tail[:], sum)
	for _, p := range [][]byte{head[:count], b.buf, tail[:]} {
		if _, err := b.f.Write(p); err != nil {
			return err
		}
	}
	b.written += uint64(count + len(b.buf) + 4)
	b.n = 0
	return b.offs.add(b.written, 8)
}

func (w *Writer) Doc(d Doc, trigrams []uint32) error {
	if w.err != nil {
		return w.err
	}
	if d.Unsearched && d.Refused {
		return w.fail(errors.New("mtsx: a document both not searched and refused"))
	}
	if len(trigrams) > 0 && (d.Unsearched || d.Refused) {
		return w.fail(errors.New("mtsx: trigrams of a file that is not indexed"))
	}
	var f [20 + binary.MaxVarintLen64 + 1]byte
	n := copy(f[:], d.Blob[:])
	n += binary.PutUvarint(f[n:], d.Size)
	if d.Unsearched {
		f[n] |= flagUnsearch
	}
	if d.Refused {
		f[n] |= flagRefused
	}
	id := uint32(w.docs.all)
	if err := w.docs.add(w, d.Path, f[:n+1]); err != nil {
		return w.fail(err)
	}
	for i, t := range trigrams {
		if t >= trigramSpace || (i > 0 && t <= trigrams[i-1]) {
			return w.fail(errors.New("mtsx: trigrams out of order or range"))
		}
	}
	switch {
	case d.Unsearched:
		trigrams = []uint32{KeyUnsearched}
	case d.Refused:
		trigrams = []uint32{KeyRefused}
	}
	for _, t := range trigrams {
		if w.total++; w.total > maxPostings {
			return w.fail(errors.New("mtsx: too many entries"))
		}
		l, ok := w.run[t]
		if !ok {
			if err := w.reserve(keyOverhead); err != nil {
				return w.fail(err)
			}
			w.runBytes += keyOverhead
		}
		if len(l) == cap(l) {
			grown := max(4, 2*cap(l))
			if err := w.reserve(int64(grown) * 4); err != nil {
				return w.fail(err)
			}
			nl := make([]uint32, len(l), grown)
			copy(nl, l)
			w.release(int64(cap(l)) * 4)
			w.runBytes += int64(grown-cap(l)) * 4
			l = nl
		}
		w.run[t] = append(l, id)
	}
	if w.runBytes >= w.runLimit {
		if err := w.spill(); err != nil {
			return w.fail(err)
		}
	}
	return nil
}

func (w *Writer) Tomb(path string) error {
	if w.err != nil {
		return w.err
	}
	if err := w.tombs.add(w, path, nil); err != nil {
		return w.fail(err)
	}
	return nil
}

func (w *Writer) spill() error {
	if len(w.run) == 0 {
		return nil
	}
	if len(w.runs) == MaxRuns {
		return errors.New("mtsx: too many runs; raise the run limit")
	}
	keysCost := int64(len(w.run)) * 4
	if err := w.reserve(runBuffer + keysCost); err != nil {
		return err
	}
	defer w.release(runBuffer + keysCost)
	keys := make([]uint32, 0, len(w.run))
	for k := range w.run {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	name := fmt.Sprintf("run%02d", len(w.runs))
	f, err := w.create(name)
	if err != nil {
		return err
	}
	bw := bufio.NewWriterSize(f, runBuffer)
	sum := crc32.New(castagnoli)
	out := io.MultiWriter(bw, sum)
	var v [binary.MaxVarintLen64]byte
	put := func(x uint64) { _, _ = out.Write(v[:binary.PutUvarint(v[:], x)]) }
	for _, k := range keys {
		l := w.run[k]
		put(uint64(k))
		put(uint64(len(l)))
		for _, id := range l {
			put(uint64(id))
		}
	}
	put(runEnd)
	_, _ = bw.Write(binary.LittleEndian.AppendUint32(nil, sum.Sum32()))
	if err := bw.Flush(); err != nil {
		return err
	}
	if err := w.commit(f); err != nil {
		return err
	}
	w.runs = append(w.runs, name)
	w.run = map[uint32][]uint32{}
	w.release(w.runBytes)
	w.runBytes = 0
	return nil
}

type runReader struct {
	r     io.ReadCloser
	br    *bufio.Reader
	sum   uint32
	key   uint32
	count uint64
	done  bool
	one   [1]byte
}

func (r *runReader) ReadByte() (byte, error) {
	c, err := r.br.ReadByte()
	if err == nil {
		r.one[0] = c
		r.sum = crc32.Update(r.sum, castagnoli, r.one[:])
	}
	return c, err
}

func (r *runReader) uvarint(limit uint64) (uint64, error) {
	v, err := binary.ReadUvarint(r)
	if err != nil || v > limit {
		return 0, corrupt("scratch run")
	}
	return v, nil
}

func (r *runReader) next(prevKey uint32, first bool) error {
	k, err := r.uvarint(runEnd)
	if err != nil {
		return err
	}
	if k == runEnd {
		want := r.sum
		var tail [4]byte
		if _, err := io.ReadFull(r.br, tail[:]); err != nil || binary.LittleEndian.Uint32(tail[:]) != want {
			return corrupt("scratch run checksum")
		}
		if _, err := r.br.ReadByte(); err != io.EOF {
			return corrupt("scratch run tail")
		}
		r.done = true
		return nil
	}
	if !first && uint32(k) <= prevKey {
		return corrupt("scratch run key order")
	}
	c, err := r.uvarint(maxCount)
	if err != nil || c == 0 {
		return corrupt("scratch run count")
	}
	r.key, r.count = uint32(k), c
	return nil
}

type countWriter struct {
	w io.Writer
	n uint64
}

func (c *countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += uint64(n)
	return n, err
}

type growable[T any] struct {
	w *Writer
	s []T
}

func (g *growable[T]) add(v T, size int64) error {
	if len(g.s) == cap(g.s) {
		grown := max(16, 2*cap(g.s))
		if err := g.w.reserve(int64(grown) * size); err != nil {
			return err
		}
		ns := make([]T, len(g.s), grown)
		copy(ns, g.s)
		g.w.release(int64(cap(g.s)) * size)
		g.s = ns
	}
	g.s = append(g.s, v)
	return nil
}

func (w *Writer) Finish(out io.Writer) (Identity, error) {
	defer w.Abort()
	if w.err != nil {
		return Identity{}, w.err
	}
	id, err := w.finish(out)
	if err != nil {
		return Identity{}, w.fail(err)
	}
	w.fail(errors.New("mtsx: writer finished"))
	return id, nil
}

func (w *Writer) finish(out io.Writer) (Identity, error) {
	for _, b := range []*blockWriter{w.docs, w.tombs} {
		if err := b.flush(); err != nil {
			return Identity{}, err
		}
		if err := w.commit(b.f); err != nil {
			return Identity{}, err
		}
	}
	if err := w.spill(); err != nil {
		return Identity{}, err
	}
	if err := w.reserve(int64(len(w.runs)) * runBuffer); err != nil {
		return Identity{}, err
	}
	var rs []*runReader
	defer func() {
		for _, r := range rs {
			r.r.Close()
		}
	}()
	for _, name := range w.runs {
		f, err := w.scratch.Open(name)
		if err != nil {
			return Identity{}, err
		}
		r := &runReader{r: f, br: bufio.NewReaderSize(f, runBuffer)}
		rs = append(rs, r)
		if err := r.next(0, true); err != nil {
			return Identity{}, err
		}
	}
	cw := &countWriter{w: out}
	docs := uint64(w.docs.all)
	keys := &growable[uint32]{w: w}
	postOffs := &growable[uint64]{w: w}
	cum := &growable[uint32]{w: w}
	list := &growable[uint32]{w: w}
	if err := errors.Join(postOffs.add(0, 8), cum.add(0, 4)); err != nil {
		return Identity{}, err
	}
	for {
		key, live := uint32(0), false
		for _, r := range rs {
			if !r.done && (!live || r.key < key) {
				key, live = r.key, true
			}
		}
		if !live {
			break
		}
		if len(keys.s) == w.keyLimit {
			return Identity{}, errors.New("mtsx: more keys than a layer holds")
		}
		list.s = list.s[:0]
		for _, r := range rs {
			if r.done || r.key != key {
				continue
			}
			for range r.count {
				id, err := r.uvarint(docs - 1)
				if err != nil || docs == 0 || (len(list.s) > 0 && uint32(id) <= list.s[len(list.s)-1]) {
					return Identity{}, corrupt("scratch run documents")
				}
				if err := list.add(uint32(id), 4); err != nil {
					return Identity{}, err
				}
			}
			if err := r.next(r.key, false); err != nil {
				return Identity{}, err
			}
		}
		size := efLen(len(list.s), docs)
		enc := int64(2*size + 8)
		if err := w.reserve(enc); err != nil {
			return Identity{}, err
		}
		_, err := cw.Write(seal(appendEF(make([]byte, 0, size+4), list.s, docs), 0))
		w.release(enc)
		if err != nil {
			return Identity{}, err
		}
		last := cum.s[len(cum.s)-1]
		if err := errors.Join(keys.add(key, 4), postOffs.add(cw.n, 8), cum.add(last+uint32(len(list.s)), 4)); err != nil {
			return Identity{}, err
		}
	}
	postEnd := cw.n
	buf := make([]byte, copyBuffer)
	for _, b := range []*blockWriter{w.docs, w.tombs} {
		f, err := w.scratch.Open(b.name)
		if err != nil {
			return Identity{}, err
		}
		_, err = io.CopyBuffer(cw, f, buf)
		f.Close()
		if err != nil {
			return Identity{}, err
		}
	}
	docEnd := postEnd + w.docs.written
	tombEnd := docEnd + w.tombs.written
	if cw.n != tombEnd {
		return Identity{}, errors.New("mtsx: scratch lost bytes")
	}
	total := uint64(cum.s[len(cum.s)-1])
	metaLen := 0
	for _, n := range []int{efLen(len(w.docs.offs.s), w.docs.written+1), efLen(len(w.tombs.offs.s), w.tombs.written+1),
		efLen(len(keys.s), keySpace), efLen(len(postOffs.s), postEnd+1), efLen(len(cum.s), total+1)} {
		if n < 0 {
			return Identity{}, errors.New("mtsx: layer too large")
		}
		metaLen += n
	}
	for _, b := range []*blockWriter{w.docs, w.tombs} {
		for _, f := range b.firsts.s {
			metaLen += len(f) + 2*binary.MaxVarintLen64
		}
	}
	if metaLen > MaxMeta || tombEnd+uint64(metaLen)+FooterSize > MaxFile {
		return Identity{}, errors.New("mtsx: layer too large")
	}
	if err := w.reserve(2 * int64(metaLen)); err != nil {
		return Identity{}, err
	}
	meta := appendEF(make([]byte, 0, metaLen), w.docs.offs.s, w.docs.written+1)
	meta = appendEF(meta, w.tombs.offs.s, w.tombs.written+1)
	meta = appendNames(meta, w.docs.firsts.s)
	meta = appendNames(meta, w.tombs.firsts.s)
	meta = appendEF(meta, keys.s, keySpace)
	meta = appendEF(meta, postOffs.s, postEnd+1)
	meta = appendEF(meta, cum.s, total+1)
	if _, err := cw.Write(meta); err != nil {
		return Identity{}, err
	}
	f := append([]byte(Magic), Version, 0, 0, 0)
	f = append(f, w.root[:]...)
	for _, v := range []uint32{uint32(w.docs.all), uint32(w.tombs.all), uint32(len(keys.s))} {
		f = binary.LittleEndian.AppendUint32(f, v)
	}
	for _, v := range []uint64{total, postEnd, docEnd, tombEnd, cw.n} {
		f = binary.LittleEndian.AppendUint64(f, v)
	}
	f = seal(binary.LittleEndian.AppendUint32(f, crc32.Checksum(meta, castagnoli)), 0)
	if _, err := cw.Write(f); err != nil {
		return Identity{}, err
	}
	return Identity{Root: w.root, Size: int64(cw.n), Checksum: binary.LittleEndian.Uint32(f[FooterSize-4:])}, nil
}

type MemScratch struct {
	mu    sync.Mutex
	files map[string][]byte
	live  int
}

func (s *MemScratch) Live() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.live
}

type memFile struct {
	s    *MemScratch
	name string
	bytes.Buffer
}

func (f *memFile) Close() error {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	if f.s.files == nil {
		f.s.files = map[string][]byte{}
	}
	f.s.files[f.name] = f.Bytes()
	f.s.live--
	return nil
}

func (f *memFile) Cancel() {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	f.s.live--
}

func (s *MemScratch) Create(name string) (ScratchFile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.live++
	return &memFile{s: s, name: name}, nil
}

func (s *MemScratch) Open(name string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.files[name]
	if !ok {
		return nil, fmt.Errorf("mtsx: no scratch file %s", name)
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}
