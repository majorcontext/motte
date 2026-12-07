package baseline

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"os"
	"path/filepath"
	"regexp"
	"regexp/syntax"
	"slices"
	"sort"
	"sync"
	"unicode/utf8"

	csindex "github.com/google/codesearch/index"

	"github.com/majorcontext/motte/internal/bucket"
)

const (
	sxMaxFile     = 2 << 20
	sxMaxTrigrams = 20000
)

type sxDoc struct {
	Path    string
	Blob    string
	Size    int64
	Refused bool
}

func sxEligible(data []byte) bool {
	return len(data) <= sxMaxFile && bytes.IndexByte(data, 0) < 0
}

func sxTrigrams(data []byte, out []uint32) []uint32 {
	out = out[:0]
	for i := 0; i+2 < len(data); i++ {
		out = append(out, uint32(data[i])<<16|uint32(data[i+1])<<8|uint32(data[i+2]))
	}
	slices.Sort(out)
	return slices.Compact(out)
}

type efList struct {
	n, l int
	low  []uint64
	high []uint64
}

func efEncode(p []uint32, u uint32) []byte {
	n := len(p)
	l := 0
	if n > 0 && int(u)/n > 1 {
		l = bits.Len32(u/uint32(n)) - 1
	}
	low := make([]uint64, (n*l+63)/64+1)
	hb := n + int(u>>l) + 2
	high := make([]uint64, (hb+63)/64+1)
	for i, v := range p {
		if l > 0 {
			lv := uint64(v) & (1<<l - 1)
			pos := i * l
			low[pos/64] |= lv << (pos % 64)
			if pos%64+l > 64 {
				low[pos/64+1] |= lv >> (64 - pos%64)
			}
		}
		h := int(v>>l) + i
		high[h/64] |= 1 << (h % 64)
	}
	for len(high) > 0 && high[len(high)-1] == 0 {
		high = high[:len(high)-1]
	}
	out := binary.AppendUvarint(nil, uint64(n))
	out = append(out, byte(l))
	out = binary.AppendUvarint(out, uint64(len(low)))
	for _, w := range low {
		out = binary.LittleEndian.AppendUint64(out, w)
	}
	out = binary.AppendUvarint(out, uint64(len(high)))
	for _, w := range high {
		out = binary.LittleEndian.AppendUint64(out, w)
	}
	return out
}

func efDecode(b []byte, out []uint32) ([]uint32, error) {
	n, m := binary.Uvarint(b)
	if m <= 0 || len(b) < m+1 {
		return nil, errors.New("ef: header")
	}
	b = b[m:]
	l := int(b[0])
	b = b[1:]
	nl, m := binary.Uvarint(b)
	b = b[m:]
	if uint64(len(b)) < nl*8 {
		return nil, errors.New("ef: low")
	}
	low := b[:nl*8]
	b = b[nl*8:]
	nh, m := binary.Uvarint(b)
	b = b[m:]
	if uint64(len(b)) < nh*8 {
		return nil, errors.New("ef: high")
	}
	high := b[:nh*8]
	lw := func(i int) uint64 { return binary.LittleEndian.Uint64(low[i*8:]) }
	out = out[:0]
	i := 0
	for w := 0; w < int(nh) && i < int(n); w++ {
		word := binary.LittleEndian.Uint64(high[w*8:])
		for word != 0 && i < int(n) {
			t := bits.TrailingZeros64(word)
			word &= word - 1
			h := uint32(w*64+t) - uint32(i)
			var lv uint64
			if l > 0 {
				pos := i * l
				lv = lw(pos/64) >> (pos % 64)
				if pos%64+l > 64 {
					lv |= lw(pos/64+1) << (64 - pos%64)
				}
				lv &= 1<<l - 1
			}
			out = append(out, h<<l|uint32(lv))
			i++
		}
	}
	if i != int(n) {
		return nil, errors.New("ef: short")
	}
	return out, nil
}

type sxRun struct {
	path string
}

type sxBuilder struct {
	dir      string
	docs     []sxDoc
	tombs    []string
	cur      map[uint32][]uint32
	curN     int
	maxN     int
	runs     []sxRun
	buf      []uint32
	peakHeld int64
}

func newSXBuilder(dir string, maxPostings int) *sxBuilder {
	return &sxBuilder{dir: dir, cur: map[uint32][]uint32{}, maxN: maxPostings}
}

func (b *sxBuilder) add(d sxDoc, data []byte) error {
	id := uint32(len(b.docs))
	b.buf = sxTrigrams(data, b.buf)
	if len(b.buf) > sxMaxTrigrams {
		d.Refused = true
		b.docs = append(b.docs, d)
		return nil
	}
	b.docs = append(b.docs, d)
	for _, t := range b.buf {
		b.cur[t] = append(b.cur[t], id)
	}
	b.curN += len(b.buf)
	if held := int64(b.curN)*4 + int64(len(b.cur))*48; held > b.peakHeld {
		b.peakHeld = held
	}
	if b.curN >= b.maxN {
		return b.spill()
	}
	return nil
}

func (b *sxBuilder) spill() error {
	if len(b.cur) == 0 {
		return nil
	}
	keys := make([]uint32, 0, len(b.cur))
	for k := range b.cur {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	p := filepath.Join(b.dir, fmt.Sprintf("run%04d", len(b.runs)))
	f, err := os.Create(p)
	if err != nil {
		return err
	}
	w := bufio.NewWriterSize(f, 1<<20)
	var tmp []byte
	for _, k := range keys {
		l := b.cur[k]
		tmp = binary.AppendUvarint(tmp[:0], uint64(k))
		tmp = binary.AppendUvarint(tmp, uint64(len(l)))
		for _, x := range l {
			tmp = binary.AppendUvarint(tmp, uint64(x))
		}
		w.Write(tmp)
	}
	if err := w.Flush(); err != nil {
		return err
	}
	f.Close()
	b.runs = append(b.runs, sxRun{path: p})
	b.cur = map[uint32][]uint32{}
	b.curN = 0
	return nil
}

type runReader struct {
	r   *bufio.Reader
	f   *os.File
	key uint32
	ids []uint32
	eof bool
}

func (rr *runReader) next() error {
	k, err := binary.ReadUvarint(rr.r)
	if err == io.EOF {
		rr.eof = true
		return nil
	}
	if err != nil {
		return err
	}
	n, err := binary.ReadUvarint(rr.r)
	if err != nil {
		return err
	}
	rr.key = uint32(k)
	rr.ids = rr.ids[:0]
	for range n {
		x, err := binary.ReadUvarint(rr.r)
		if err != nil {
			return err
		}
		rr.ids = append(rr.ids, uint32(x))
	}
	return nil
}

func (b *sxBuilder) finish(tree string) ([]byte, error) {
	if err := b.spill(); err != nil {
		return nil, err
	}
	var rs []*runReader
	for _, r := range b.runs {
		f, err := os.Open(r.path)
		if err != nil {
			return nil, err
		}
		rr := &runReader{r: bufio.NewReaderSize(f, 1<<20), f: f}
		if err := rr.next(); err != nil {
			return nil, err
		}
		rs = append(rs, rr)
	}
	defer func() {
		for _, rr := range rs {
			rr.f.Close()
			os.Remove(rr.f.Name())
		}
	}()
	u := uint32(len(b.docs))
	var out []byte
	var keys []uint32
	var offs []uint64
	var list []uint32
	for {
		min := uint32(0xffffffff)
		any := false
		for _, rr := range rs {
			if !rr.eof && (!any || rr.key < min) {
				min = rr.key
				any = true
			}
		}
		if !any {
			break
		}
		list = list[:0]
		for _, rr := range rs {
			if !rr.eof && rr.key == min {
				list = append(list, rr.ids...)
				if err := rr.next(); err != nil {
					return nil, err
				}
			}
		}
		keys = append(keys, min)
		offs = append(offs, uint64(len(out)))
		out = append(out, efEncode(list, u)...)
	}
	offs = append(offs, uint64(len(out)))
	postEnd := uint64(len(out))
	for _, d := range b.docs {
		out = binary.AppendUvarint(out, uint64(len(d.Path)))
		out = append(out, d.Path...)
		out = append(out, d.Blob...)
		out = binary.AppendUvarint(out, uint64(d.Size))
		if d.Refused {
			out = append(out, 1)
		} else {
			out = append(out, 0)
		}
	}
	docEnd := uint64(len(out))
	for _, t := range b.tombs {
		out = binary.AppendUvarint(out, uint64(len(t)))
		out = append(out, t...)
	}
	tombEnd := uint64(len(out))
	for i, k := range keys {
		out = binary.LittleEndian.AppendUint32(out, k)
		out = binary.LittleEndian.AppendUint64(out, offs[i])
	}
	out = binary.LittleEndian.AppendUint64(out, offs[len(offs)-1])
	dictEnd := uint64(len(out))
	out = append(out, tree...)
	for _, v := range []uint64{postEnd, docEnd, tombEnd, dictEnd, uint64(len(b.docs)), uint64(len(keys)), uint64(len(b.tombs))} {
		out = binary.LittleEndian.AppendUint64(out, v)
	}
	out = append(out, "MTSX"...)
	return out, nil
}

type rangeCache struct {
	mu    sync.Mutex
	max   int64
	n     int64
	m     map[string][]byte
	order []string
	hits  int64
	miss  int64
}

func newRangeCache(max int64) *rangeCache { return &rangeCache{max: max, m: map[string][]byte{}} }

func (c *rangeCache) get(ctx context.Context, st bucket.Store, key string, off, n int64) ([]byte, error) {
	k := fmt.Sprintf("%s:%d:%d", key, off, n)
	c.mu.Lock()
	if b, ok := c.m[k]; ok {
		c.hits++
		c.mu.Unlock()
		return b, nil
	}
	c.miss++
	c.mu.Unlock()
	b, err := st.GetRange(ctx, key, off, n)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	if _, ok := c.m[k]; !ok && int64(len(b)) <= c.max {
		c.m[k] = b
		c.order = append(c.order, k)
		c.n += int64(len(b))
		for c.n > c.max && len(c.order) > 0 {
			old := c.order[0]
			c.order = c.order[1:]
			c.n -= int64(len(c.m[old]))
			delete(c.m, old)
		}
	}
	c.mu.Unlock()
	return b, nil
}

type sxLayer struct {
	key     string
	tree    string
	docs    []sxDoc
	tombs   []string
	keys    []uint32
	offs    []uint64
	refused []uint32
	byPath  map[string]uint32
	size    int64
}

func openSXLayer(ctx context.Context, st bucket.Store, rc *rangeCache, key string, size int64) (*sxLayer, error) {
	tail, err := st.GetRange(ctx, key, size-40-56-4, 40+56+4)
	if err != nil {
		return nil, err
	}
	if string(tail[len(tail)-4:]) != "MTSX" {
		return nil, errors.New("sx: magic")
	}
	tree := string(tail[:40])
	v := make([]uint64, 7)
	for i := range v {
		v[i] = binary.LittleEndian.Uint64(tail[40+i*8:])
	}
	postEnd, docEnd, tombEnd, dictEnd, ndocs, nkeys, ntombs := v[0], v[1], v[2], v[3], v[4], v[5], v[6]
	meta, err := st.GetRange(ctx, key, int64(postEnd), int64(dictEnd-postEnd))
	if err != nil {
		return nil, err
	}
	l := &sxLayer{key: key, tree: tree, byPath: map[string]uint32{}, size: size}
	d := meta[:docEnd-postEnd]
	for i := uint64(0); i < ndocs; i++ {
		n, m := binary.Uvarint(d)
		d = d[m:]
		p := string(d[:n])
		d = d[n:]
		blob := string(d[:40])
		d = d[40:]
		sz, m := binary.Uvarint(d)
		d = d[m:]
		ref := d[0] == 1
		d = d[1:]
		l.byPath[p] = uint32(len(l.docs))
		if ref {
			l.refused = append(l.refused, uint32(len(l.docs)))
		}
		l.docs = append(l.docs, sxDoc{Path: p, Blob: blob, Size: int64(sz), Refused: ref})
	}
	t := meta[docEnd-postEnd : tombEnd-postEnd]
	for i := uint64(0); i < ntombs; i++ {
		n, m := binary.Uvarint(t)
		t = t[m:]
		l.tombs = append(l.tombs, string(t[:n]))
		t = t[n:]
	}
	k := meta[tombEnd-postEnd:]
	for i := uint64(0); i < nkeys; i++ {
		l.keys = append(l.keys, binary.LittleEndian.Uint32(k[i*12:]))
		l.offs = append(l.offs, binary.LittleEndian.Uint64(k[i*12+4:]))
	}
	l.offs = append(l.offs, binary.LittleEndian.Uint64(k[nkeys*12:]))
	return l, nil
}

func (l *sxLayer) heapBytes() int64 {
	n := int64(len(l.keys))*12 + int64(len(l.docs))*80
	for _, d := range l.docs {
		n += int64(len(d.Path)) * 2
	}
	return n
}

func (l *sxLayer) postings(ctx context.Context, st bucket.Store, rc *rangeCache, tri uint32) ([]uint32, error) {
	i, ok := slices.BinarySearch(l.keys, tri)
	if !ok {
		return nil, nil
	}
	b, err := rc.get(ctx, st, l.key, int64(l.offs[i]), int64(l.offs[i+1]-l.offs[i]))
	if err != nil {
		return nil, err
	}
	return efDecode(b, nil)
}

func planTrigrams(q *csindex.Query, out map[uint32]bool) {
	for _, t := range q.Trigram {
		out[uint32(t[0])<<16|uint32(t[1])<<8|uint32(t[2])] = true
	}
	for _, s := range q.Sub {
		planTrigrams(s, out)
	}
}

func evalPlan(q *csindex.Query, lists map[uint32][]uint32, all []uint32) []uint32 {
	switch q.Op {
	case csindex.QAll:
		return all
	case csindex.QNone:
		return nil
	}
	var cur []uint32
	first := true
	combine := func(p []uint32) {
		if first {
			cur = slices.Clone(p)
			first = false
			return
		}
		if q.Op == csindex.QAnd {
			cur = intersectU(cur, p)
		} else {
			cur = unionU(cur, p)
		}
	}
	for _, t := range q.Trigram {
		combine(lists[uint32(t[0])<<16|uint32(t[1])<<8|uint32(t[2])])
	}
	for _, s := range q.Sub {
		combine(evalPlan(s, lists, all))
	}
	return cur
}

func evalPlanSet(q *csindex.Query, has func(uint32) bool) bool {
	switch q.Op {
	case csindex.QAll:
		return true
	case csindex.QNone:
		return false
	}
	and := q.Op == csindex.QAnd
	for _, t := range q.Trigram {
		v := has(uint32(t[0])<<16 | uint32(t[1])<<8 | uint32(t[2]))
		if and && !v {
			return false
		}
		if !and && v {
			return true
		}
	}
	for _, s := range q.Sub {
		v := evalPlanSet(s, has)
		if and && !v {
			return false
		}
		if !and && v {
			return true
		}
	}
	return and
}

func intersectU(a, b []uint32) []uint32 {
	var o []uint32
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] == b[j]:
			o = append(o, a[i])
			i++
			j++
		case a[i] < b[j]:
			i++
		default:
			j++
		}
	}
	return o
}

func unionU(a, b []uint32) []uint32 {
	o := make([]uint32, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		switch {
		case j >= len(b) || (i < len(a) && a[i] < b[j]):
			o = append(o, a[i])
			i++
		case i >= len(a) || b[j] < a[i]:
			o = append(o, b[j])
			j++
		default:
			o = append(o, a[i])
			i++
			j++
		}
	}
	return o
}

type sxQuery struct {
	Name       string `json:"name"`
	Pattern    string `json:"pattern"`
	Regex      bool   `json:"regex"`
	IgnoreCase bool   `json:"ignore_case"`
	Path       string `json:"path"`
}

func (q sxQuery) compile() (*regexp.Regexp, *csindex.Query, *regexp.Regexp, error) {
	p := q.Pattern
	if !q.Regex {
		p = regexp.QuoteMeta(p)
	}
	flags := "(?m)"
	if q.IgnoreCase {
		flags = "(?mi)"
	}
	re, err := regexp.Compile(flags + p)
	if err != nil {
		return nil, nil, nil, err
	}
	sre, err := syntax.Parse(flags+p, syntax.Perl)
	if err != nil {
		return nil, nil, nil, err
	}
	var pre *regexp.Regexp
	if q.Path != "" {
		pre = regexp.MustCompile(q.Path)
	}
	return re, csindex.RegexpQuery(sre), pre, nil
}

type sxLine struct {
	Number int   `json:"number"`
	Starts []int `json:"starts"`
}

type sxHit struct {
	Path  string   `json:"path"`
	Lines []sxLine `json:"lines"`
	bytes int
}

func matchFile(re *regexp.Regexp, data []byte) ([]sxLine, int) {
	locs := re.FindAllIndex(data, -1)
	if len(locs) == 0 {
		return nil, 0
	}
	var lines []sxLine
	line, pos, lineStart := 1, 0, 0
	enc := 0
	for _, l := range locs {
		for pos < l[0] {
			nl := bytes.IndexByte(data[pos:l[0]], '\n')
			if nl < 0 {
				pos = l[0]
				break
			}
			pos += nl + 1
			line++
			lineStart = pos
		}
		if len(lines) == 0 || lines[len(lines)-1].Number != line {
			if len(lines) == 100 {
				break
			}
			end := bytes.IndexByte(data[lineStart:], '\n')
			if end < 0 {
				end = len(data) - lineStart
			}
			enc += min(end, 512) + 64
			lines = append(lines, sxLine{Number: line})
		}
		lines[len(lines)-1].Starts = append(lines[len(lines)-1].Starts, l[0]-lineStart)
		_ = utf8.RuneLen
	}
	return lines, enc
}

type sxAnswer struct {
	Files      []sxHit `json:"files"`
	Complete   bool    `json:"complete"`
	Reason     string  `json:"reason"`
	Candidates int     `json:"candidates"`
	Verified   int     `json:"verified"`
	VerifiedB  int64   `json:"verified_bytes"`
}

func (a sxAnswer) key() string {
	var b bytes.Buffer
	for _, h := range a.Files {
		fmt.Fprintf(&b, "%s", h.Path)
		for _, l := range h.Lines {
			fmt.Fprintf(&b, " %d%v", l.Number, l.Starts)
		}
		b.WriteByte('\n')
	}
	fmt.Fprintf(&b, "complete=%v reason=%s", a.Complete, a.Reason)
	return b.String()
}

type sxCand struct {
	path string
	blob string
	size int64
}

func sortCands(c []sxCand) {
	sort.Slice(c, func(i, j int) bool { return c[i].path < c[j].path })
}
