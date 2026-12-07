package treeindex

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/majorcontext/motte/internal/gitpack"
)

const (
	Magic   = "MTIX"
	Version = 1
	// HeaderLen is the magic, the version, the creation time, the length of the object and the root tree.
	HeaderLen = 4 + 1 + 8 + 8 + 20
	// MaxObject bounds an index that a reader accepts or a writer keeps.
	MaxObject = 32 << 20
	// MaxEntries bounds the entries of an index, counted once for each place that a directory appears.
	MaxEntries = 1 << 19
	// MaxTreeBytes bounds the size of the tree objects of an index: the expanded names and 29 bytes of each entry.
	MaxTreeBytes = 24 << 20
	maxBlock     = 512
	// BlockEntries is the entries that a block holds at least before the next directory starts a new block.
	BlockEntries = 256
	restart      = 16
	oddMode      = 255
)

var (
	ErrCorrupt = errors.New("treeindex: the index is damaged")
	ErrVersion = errors.New("treeindex: unknown version")
	ErrTooBig  = errors.New("treeindex: the index is too large")
)

// Entry is one entry of a tree. A directory and a gitlink have size 0.
type Entry struct {
	Name string
	Mode uint32
	ID   gitpack.SHA
	Size int64
}

func (e Entry) IsDir() bool { return e.Mode == 0o40000 }

// Tree is a directory: its tree id and its entries in the order of the tree object.
type Tree struct {
	ID      gitpack.SHA
	Entries []Entry
}

var standardModes = [...]uint32{0o100644, 0o100755, 0o120000, 0o40000, 0o160000}

func modeClass(m uint32) byte {
	for i, s := range standardModes {
		if s == m {
			return byte(i)
		}
	}
	return oddMode
}

var (
	zenc, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault), zstd.WithEncoderConcurrency(1))
)

// gitOrder sorts entries as a tree object does: a directory sorts as its name and a slash.
func gitOrder(es []Entry) {
	key := func(e Entry) string {
		if e.IsDir() {
			return e.Name + "/"
		}
		return e.Name
	}
	sort.Slice(es, func(i, j int) bool { return key(es[i]) < key(es[j]) })
}

// TreeBytes is the tree object of the entries, which it sorts in the order of a tree object.
func TreeBytes(es []Entry) []byte {
	s := append([]Entry(nil), es...)
	gitOrder(s)
	var out []byte
	for _, e := range s {
		out = strconv.AppendUint(out, uint64(e.Mode), 8)
		out = append(out, ' ')
		out = append(out, e.Name...)
		out = append(out, 0)
		out = append(out, e.ID[:]...)
	}
	return out
}

// Encode writes the index of the tree root, from trees that hold root and every tree below it (a tree that no entry
// names is ignored). A tree below root that is missing makes it fail, and so does a tree with a gitlink to nothing:
// a gitlink names a commit of another repository and is a leaf.
func Encode(root gitpack.SHA, trees []Tree, at time.Time) ([]byte, error) {
	byID := make(map[gitpack.SHA]*Tree, len(trees))
	for i := range trees {
		byID[trees[i].ID] = &trees[i]
	}
	rt, ok := byID[root]
	if !ok {
		return nil, fmt.Errorf("treeindex: the root tree %s is not among the trees", root)
	}
	dirs := []*Tree{rt}
	order := make([][]Entry, 0, len(trees))
	total := 0
	for i := 0; i < len(dirs); i++ {
		if total += len(dirs[i].Entries); total > MaxEntries {
			return nil, ErrTooBig
		}
		es := append([]Entry(nil), dirs[i].Entries...)
		sort.Slice(es, func(a, b int) bool { return es[a].Name < es[b].Name })
		for j := 1; j < len(es); j++ {
			if es[j].Name == es[j-1].Name {
				return nil, fmt.Errorf("treeindex: the tree %s names %q twice", dirs[i].ID, es[j].Name)
			}
		}
		order = append(order, es)
		for _, e := range es {
			if e.IsDir() {
				t, ok := byID[e.ID]
				if !ok {
					return nil, fmt.Errorf("treeindex: the tree %s is not among the trees", e.ID)
				}
				dirs = append(dirs, t)
			}
		}
	}
	starts := make([]uint32, 0, len(order)+1)
	var isDir []bool
	var blocks [][]byte
	var bstart []uint32
	var cur []Entry
	curFirst, global := 0, 0
	flush := func() {
		if len(cur) == 0 {
			return
		}
		bstart = append(bstart, uint32(curFirst))
		blocks = append(blocks, zenc.EncodeAll(encodeBlock(cur), nil))
		cur = cur[:0]
	}
	for _, es := range order {
		starts = append(starts, uint32(global))
		if len(cur) > 0 && len(cur)+len(es) > BlockEntries {
			flush()
		}
		for _, e := range es {
			if len(cur) == 0 {
				curFirst = global
			}
			cur = append(cur, e)
			isDir = append(isDir, e.IsDir())
			global++
			if len(cur) >= BlockEntries && len(es) > BlockEntries {
				flush()
			}
		}
	}
	flush()
	starts = append(starts, uint32(global))
	dv := NewBitVec(global)
	for i, d := range isDir {
		if d {
			dv.Set(i)
		}
	}
	out := make([]byte, HeaderLen, 1<<20)
	copy(out, Magic)
	out[4] = Version
	binary.BigEndian.PutUint64(out[5:13], uint64(at.UnixNano()))
	copy(out[21:], root[:])
	out = binary.AppendUvarint(out, uint64(len(order)))
	out = binary.AppendUvarint(out, uint64(global))
	out = binary.AppendUvarint(out, uint64(len(blocks)))
	out = NewEF(starts, uint32(global)).appendTo(out)
	out = dv.appendTo(out)
	for _, s := range bstart {
		out = binary.LittleEndian.AppendUint32(out, s)
	}
	off := uint32(0)
	for _, b := range blocks {
		out = binary.LittleEndian.AppendUint32(out, off)
		off += uint32(len(b))
	}
	out = binary.LittleEndian.AppendUint32(out, off)
	for _, b := range blocks {
		out = append(out, b...)
	}
	if len(out) > MaxObject {
		return nil, ErrTooBig
	}
	binary.BigEndian.PutUint64(out[13:21], uint64(len(out)))
	return out, nil
}

func encodeBlock(ents []Entry) []byte {
	var names, sizes, odd []byte
	var nameOff, sizeOff []uint32
	prev := ""
	nodd := 0
	for i, e := range ents {
		if i%restart == 0 {
			nameOff = append(nameOff, uint32(len(names)))
			sizeOff = append(sizeOff, uint32(len(sizes)))
			names = binary.AppendUvarint(names, uint64(len(e.Name)))
			names = append(names, e.Name...)
		} else {
			s := 0
			for s < len(prev) && s < len(e.Name) && prev[s] == e.Name[s] {
				s++
			}
			names = binary.AppendUvarint(names, uint64(s))
			names = binary.AppendUvarint(names, uint64(len(e.Name)-s))
			names = append(names, e.Name[s:]...)
		}
		prev = e.Name
		sizes = binary.AppendUvarint(sizes, uint64(e.Size))
		if modeClass(e.Mode) == oddMode {
			odd = binary.AppendUvarint(odd, uint64(i))
			odd = binary.AppendUvarint(odd, uint64(e.Mode))
			nodd++
		}
	}
	var b []byte
	b = binary.AppendUvarint(b, uint64(len(ents)))
	b = binary.AppendUvarint(b, uint64(len(names)))
	b = binary.AppendUvarint(b, uint64(len(sizes)))
	for i := range nameOff {
		b = binary.LittleEndian.AppendUint32(b, nameOff[i])
		b = binary.LittleEndian.AppendUint32(b, sizeOff[i])
	}
	b = append(b, names...)
	for _, e := range ents {
		b = append(b, modeClass(e.Mode))
	}
	b = append(b, sizes...)
	for _, e := range ents {
		b = append(b, e.ID[:]...)
	}
	b = binary.AppendUvarint(b, uint64(nodd))
	return append(b, odd...)
}

// Head reads the creation time, the length and the root tree of an index from its first bytes.
func Head(b []byte) (at time.Time, total int64, root gitpack.SHA, err error) {
	if len(b) < HeaderLen || string(b[:4]) != Magic {
		return at, 0, root, ErrCorrupt
	}
	if b[4] != Version {
		return at, 0, root, ErrVersion
	}
	copy(root[:], b[21:41])
	return time.Unix(0, int64(binary.BigEndian.Uint64(b[5:13]))), int64(binary.BigEndian.Uint64(b[13:21])), root, nil
}

type block struct {
	raw                           []byte
	n                             int
	tab, names, modes, sizes, ids int
	odd                           int
	odds                          map[int]uint32
}

// frameSlack is what a decoder can pass its limit by before it refuses a frame: it checks the size after each block of
// the frame, and a block is at most 128 KiB.
const frameSlack = 256 << 10

// oneFrame reports whether comp is exactly one frame, found from its block headers, so that no frame follows the first
// one.
func oneFrame(comp []byte, h zstd.Header) bool {
	o := h.HeaderSize
	for {
		if o+3 > len(comp) {
			return false
		}
		bh := uint32(comp[o]) | uint32(comp[o+1])<<8 | uint32(comp[o+2])<<16
		o += 3
		size := int(bh >> 3)
		if bh>>1&3 != 1 {
			o += size
		} else {
			o++
		}
		if bh&1 == 1 {
			break
		}
	}
	if h.HasCheckSum {
		o += 4
	}
	return o == len(comp)
}

// blockClasses are the limits of the decoders of blocks: a decoder refuses to make more bytes than its limit from any
// number of frames, so the limit that is charged is the most that a block can make.
var blockClasses = []int64{64 << 10, 512 << 10, 4 << 20, maxBlockRaw}

var blockDecoders = func() []*zstd.Decoder {
	var out []*zstd.Decoder
	for _, c := range blockClasses {
		d, _ := zstd.NewReader(nil, zstd.WithDecoderConcurrency(0), zstd.WithDecoderMaxMemory(uint64(c)))
		out = append(out, d)
	}
	return out
}()

// inflate decompresses comp with the decoder of the smallest class that holds size bytes.
func inflate(comp []byte, class int) ([]byte, error) {
	raw, err := blockDecoders[class].DecodeAll(comp, nil)
	if err != nil {
		return nil, ErrCorrupt
	}
	return raw, nil
}

// maxBlockRaw bounds a block after decompression.
const maxBlockRaw = 8 << 20

// readBlock decompresses a block. The size after decompression is read from the frame header, when the frame has one
// (the encoder omits it below about 1 KiB, and maxBlockRaw stands for it then). The charge is the limit of the decoder
// class that holds that size, and is made before any byte is decompressed.
func readBlock(comp []byte, charge func(raw int64) error) (*block, error) {
	var h zstd.Header
	if err := h.Decode(comp); err != nil || h.Skippable || h.HasFCS && h.FrameContentSize > maxBlockRaw || !oneFrame(comp, h) {
		return nil, ErrCorrupt
	}
	size := int64(maxBlockRaw)
	if h.HasFCS {
		size = int64(h.FrameContentSize)
	}
	class := 0
	for blockClasses[class] < size {
		class++
	}
	if charge != nil {
		if err := charge(blockClasses[class] + frameSlack); err != nil {
			return nil, err
		}
	}
	raw, err := inflate(comp, class)
	if err != nil || h.HasFCS && int64(len(raw)) != size {
		return nil, ErrCorrupt
	}
	n, k := binary.Uvarint(raw)
	nl, k2 := binary.Uvarint(raw[min(k, len(raw)):])
	sl, k3 := binary.Uvarint(raw[min(k+k2, len(raw)):])
	if k <= 0 || k2 <= 0 || k3 <= 0 || n == 0 || n > maxBlock {
		return nil, ErrCorrupt
	}
	hl := k + k2 + k3
	g := (int(n) + restart - 1) / restart
	b := &block{raw: raw, n: int(n), tab: hl}
	b.names = hl + g*8
	b.modes = b.names + int(nl)
	b.sizes = b.modes + int(n)
	b.ids = b.sizes + int(sl)
	b.odd = b.ids + int(n)*20
	if nl > uint64(len(raw)) || sl > uint64(len(raw)) || b.odd >= len(raw) {
		return nil, ErrCorrupt
	}
	if err := b.readOdd(raw); err != nil {
		return nil, err
	}
	return b, nil
}

func (d *block) nameOff(g int) int {
	return d.names + int(binary.LittleEndian.Uint32(d.raw[d.tab+g*8:]))
}

func (d *block) sizeOff(g int) int {
	return d.sizes + int(binary.LittleEndian.Uint32(d.raw[d.tab+g*8+4:]))
}

func (d *block) key(g int) []byte {
	o := d.nameOff(g)
	l, k := binary.Uvarint(d.raw[o:])
	return d.raw[o+k : o+k+int(l)]
}

func (d *block) walkGroup(g int, buf []byte, fn func(i int, name []byte) bool) {
	o := d.nameOff(g)
	end := min((g+1)*restart, d.n)
	buf = buf[:0]
	for i := g * restart; i < end; i++ {
		if i%restart == 0 {
			l, k := binary.Uvarint(d.raw[o:])
			buf = append(buf[:0], d.raw[o+k:o+k+int(l)]...)
			o += k + int(l)
		} else {
			s, k := binary.Uvarint(d.raw[o:])
			o += k
			l, k := binary.Uvarint(d.raw[o:])
			o += k
			buf = append(buf[:s], d.raw[o:o+int(l)]...)
			o += int(l)
		}
		if fn(i, buf) {
			return
		}
	}
}

func (d *block) search(a, z int, name string) int {
	gs, ge := a/restart, (z-1)/restart
	lo, hi := gs+1, ge+1
	for lo < hi {
		m := (lo + hi) / 2
		if string(d.key(m)) <= name {
			lo = m + 1
		} else {
			hi = m
		}
	}
	found := -1
	var scratch [256]byte
	d.walkGroup(lo-1, scratch[:0], func(i int, nm []byte) bool {
		switch {
		case i < a:
			return false
		case i >= z || string(nm) > name:
			return true
		case string(nm) == name:
			found = i
			return true
		}
		return false
	})
	return found
}

// readOdd reads the modes that are none of the five of git and checks that they belong to the entries whose mode
// byte is the escape, and only to them.
func (d *block) readOdd(raw []byte) error {
	o := d.odd
	cnt, k := binary.Uvarint(raw[o:])
	if k <= 0 || cnt > uint64(d.n) {
		return ErrCorrupt
	}
	o += k
	d.odds = make(map[int]uint32, cnt)
	for range cnt {
		idx, k := binary.Uvarint(raw[o:])
		if k <= 0 || idx >= uint64(d.n) || raw[d.modes+int(idx)] != oddMode {
			return ErrCorrupt
		}
		o += k
		m, k := binary.Uvarint(raw[o:])
		if k <= 0 || m > 1<<32-1 {
			return ErrCorrupt
		}
		o += k
		d.odds[int(idx)] = uint32(m)
	}
	if o != len(raw) {
		return ErrCorrupt
	}
	for i := range d.n {
		if c := raw[d.modes+i]; int(c) >= len(standardModes) && (c != oddMode || d.odds[i] == 0) {
			return ErrCorrupt
		}
	}
	return nil
}

func (d *block) mode(i int) uint32 {
	if c := d.raw[d.modes+i]; int(c) < len(standardModes) {
		return standardModes[c]
	}
	return d.odds[i]
}

func (d *block) entry(i int) Entry {
	e := Entry{Mode: d.mode(i)}
	o := d.sizeOff(i / restart)
	for range i % restart {
		_, k := binary.Uvarint(d.raw[o:])
		o += k
	}
	sz, _ := binary.Uvarint(d.raw[o:])
	e.Size = int64(sz)
	copy(e.ID[:], d.raw[d.ids+i*20:])
	return e
}

// nameBytes is the total length of the names of the entries [a,z), read from the lengths in the block without making a
// name.
func (d *block) nameBytes(a, z int) (int64, bool) {
	var total int64
	for g := a / restart; g <= (z-1)/restart; g++ {
		o := d.nameOff(g)
		prev := 0
		for i := g * restart; i < min((g+1)*restart, d.n); i++ {
			var n int
			if i%restart == 0 {
				l, k := binary.Uvarint(d.raw[o:])
				if k <= 0 || l > uint64(len(d.raw)) {
					return 0, false
				}
				n, o = int(l), o+k+int(l)
			} else {
				sh, k := binary.Uvarint(d.raw[o:])
				if k <= 0 || sh > uint64(prev) {
					return 0, false
				}
				o += k
				l, k := binary.Uvarint(d.raw[o:])
				if k <= 0 || l > uint64(len(d.raw)) {
					return 0, false
				}
				n, o = int(sh)+int(l), o+k+int(l)
			}
			prev = n
			if i >= a && i < z {
				total += int64(n)
			}
		}
	}
	return total, true
}

func (d *block) entries(a, z int) []Entry {
	out := make([]Entry, 0, z-a)
	var scratch [256]byte
	for g := a / restart; g <= (z-1)/restart; g++ {
		d.walkGroup(g, scratch[:0], func(i int, nm []byte) bool {
			if i >= a && i < z {
				e := d.entry(i)
				e.Name = string(nm)
				out = append(out, e)
			}
			return i >= z
		})
	}
	return out
}

// Index is an encoded index, opened for reads.
type Index struct {
	Root         gitpack.SHA
	Created      time.Time
	ndirs, nents int
	dirOff       *EF
	isDir        *BitVec
	bstart       []uint32
	boff         []uint32
	data         []byte
}

// NumEntries is the number of entries of the index.
func (ix *Index) NumEntries() int { return ix.nents }

// Open checks the header and the tables of an index. It accepts no object that has another length than the one in its
// header, and no version but Version.
func Open(b []byte) (ix *Index, err error) {
	defer func() {
		if recover() != nil {
			ix, err = nil, ErrCorrupt
		}
	}()
	at, total, root, err := Head(b)
	if err != nil {
		return nil, err
	}
	if total != int64(len(b)) || len(b) > MaxObject {
		return nil, ErrCorrupt
	}
	ix = &Index{Root: root, Created: at}
	rest := b[HeaderLen:]
	var vals [3]uint64
	for i := range vals {
		v, k := binary.Uvarint(rest)
		if k <= 0 {
			return nil, ErrCorrupt
		}
		vals[i], rest = v, rest[k:]
	}
	if vals[0] > vals[1]+1 || vals[1] > MaxEntries {
		return nil, ErrCorrupt
	}
	ix.ndirs, ix.nents = int(vals[0]), int(vals[1])
	if vals[2] > vals[1]+1 {
		return nil, ErrCorrupt
	}
	nblocks := int(vals[2])
	var ok bool
	if ix.dirOff, rest, ok = readEF(rest); !ok {
		return nil, ErrCorrupt
	}
	if ix.isDir, rest, ok = readBitVec(rest); !ok {
		return nil, ErrCorrupt
	}
	if ix.ndirs == 0 || ix.dirOff.n != ix.ndirs+1 || ix.isDir.n != ix.nents || len(rest) < nblocks*8+4 || ix.checkDirs() != nil {
		return nil, ErrCorrupt
	}
	for i := range nblocks {
		ix.bstart = append(ix.bstart, binary.LittleEndian.Uint32(rest[i*4:]))
	}
	rest = rest[nblocks*4:]
	for i := 0; i <= nblocks; i++ {
		ix.boff = append(ix.boff, binary.LittleEndian.Uint32(rest[i*4:]))
	}
	ix.data = rest[(nblocks+1)*4:]
	if int(ix.boff[nblocks]) != len(ix.data) {
		return nil, ErrCorrupt
	}
	if nblocks > 0 && (ix.bstart[0] != 0 || int(ix.bstart[nblocks-1]) >= ix.nents) {
		return nil, ErrCorrupt
	}
	for i := range nblocks {
		if ix.boff[i] > ix.boff[i+1] || (i > 0 && ix.bstart[i] <= ix.bstart[i-1]) {
			return nil, ErrCorrupt
		}
	}
	return ix, nil
}

// block reads block i and checks that it holds exactly the entries from its start to the start of the next block, so
// that the blocks cover the entries once and a range of entries is not decoded again for each block that it meets.
// checkDirs checks that the directories start at the first entry and end at the last one.
func (ix *Index) checkDirs() error {
	if ix.dirOff.Get(0) != 0 || int(ix.dirOff.Get(ix.ndirs)) != ix.nents {
		return ErrCorrupt
	}
	return nil
}

func (ix *Index) block(i int, charge func(raw int64) error) (*block, error) {
	b, err := readBlock(ix.data[ix.boff[i]:ix.boff[i+1]], charge)
	if err != nil {
		return nil, err
	}
	end := ix.nents
	if i+1 < len(ix.bstart) {
		end = int(ix.bstart[i+1])
	}
	if b.n != end-int(ix.bstart[i]) {
		return nil, ErrCorrupt
	}
	return b, nil
}

func (ix *Index) blockOf(entry int) int {
	return sort.Search(len(ix.bstart), func(i int) bool { return int(ix.bstart[i]) > entry }) - 1
}

func (ix *Index) find(dir int, name string) (g int, b *block, i int, err error) {
	lo, hi := int(ix.dirOff.Get(dir)), int(ix.dirOff.Get(dir+1))
	for bi := ix.blockOf(lo); bi >= 0 && bi < len(ix.bstart) && int(ix.bstart[bi]) < hi; bi++ {
		b, err := ix.block(bi, nil)
		if err != nil {
			return 0, nil, 0, err
		}
		first := int(ix.bstart[bi])
		a, z := max(lo-first, 0), min(hi-first, b.n)
		if nb, ok := b.nameBytes(a, z); !ok || nb+29*int64(z-a) > MaxTreeBytes {
			return 0, nil, 0, ErrCorrupt
		}
		if i := b.search(a, z, name); i >= 0 {
			return first + i, b, i, nil
		}
	}
	return -1, nil, 0, nil
}

// Lookup returns the entry at the path, which has no leading slash and names every directory from the root.
func (ix *Index) Lookup(segs []string) (e Entry, ok bool, err error) {
	defer func() {
		if recover() != nil {
			e, ok, err = Entry{}, false, ErrCorrupt
		}
	}()
	dir := 0
	for n, s := range segs {
		g, b, i, err := ix.find(dir, s)
		if err != nil || g < 0 {
			return Entry{}, false, err
		}
		if n == len(segs)-1 {
			e := b.entry(i)
			e.Name = s
			return e, true, nil
		}
		if !ix.isDir.Get(g) {
			return Entry{}, false, nil
		}
		dir = ix.isDir.Rank1(g) + 1
	}
	return Entry{}, false, nil
}

// ReadDir returns the entries of the directory at the path in name order.
func (ix *Index) ReadDir(segs []string) (out []Entry, ok bool, err error) {
	defer func() {
		if recover() != nil {
			out, ok, err = nil, false, ErrCorrupt
		}
	}()
	dir := 0
	for _, s := range segs {
		g, _, _, err := ix.find(dir, s)
		if err != nil || g < 0 || !ix.isDir.Get(g) {
			return nil, false, err
		}
		dir = ix.isDir.Rank1(g) + 1
	}
	out, err = ix.readDir(dir)
	return out, err == nil, err
}

func (ix *Index) readDir(dir int) ([]Entry, error) {
	lo, hi := int(ix.dirOff.Get(dir)), int(ix.dirOff.Get(dir+1))
	var out []Entry
	var listed int64
	for bi := ix.blockOf(lo); bi >= 0 && bi < len(ix.bstart) && int(ix.bstart[bi]) < hi; bi++ {
		b, err := ix.block(bi, nil)
		if err != nil {
			return nil, err
		}
		first := int(ix.bstart[bi])
		a, z := max(lo-first, 0), min(hi-first, b.n)
		if a < z {
			nb, ok := b.nameBytes(a, z)
			if listed += nb + 29*int64(z-a); !ok || listed > MaxTreeBytes {
				return nil, ErrCorrupt
			}
			out = append(out, b.entries(a, z)...)
		}
	}
	return out, nil
}

// Trees decodes every directory and checks the index against the root tree: each tree is rebuilt in the order of a
// tree object and hashed from the leaves up, so every tree id in the index and the root must be the one that its
// entries give. It returns the trees in breadth-first order with their entries in the order of the tree object.
func (ix *Index) Trees(root gitpack.SHA, charge func(nameBytes int64) error) (trees []Tree, err error) {
	defer func() {
		if recover() != nil {
			trees, err = nil, ErrCorrupt
		}
	}()
	if ix.Root != root {
		return nil, ErrCorrupt
	}
	dirs := make([][]Entry, ix.ndirs)
	cache := map[int]*block{}
	var names int64
	for d := range ix.ndirs {
		lo, hi := int(ix.dirOff.Get(d)), int(ix.dirOff.Get(d+1))
		if lo > hi || hi > ix.nents {
			return nil, ErrCorrupt
		}
		for bi := ix.blockOf(lo); bi >= 0 && bi < len(ix.bstart) && int(ix.bstart[bi]) < hi; bi++ {
			b, ok := cache[bi]
			if !ok {
				var err error
				if b, err = ix.block(bi, func(raw int64) error {
					if charge == nil {
						return nil
					}
					return charge(names + raw)
				}); err != nil {
					return nil, err
				}
				cache = map[int]*block{bi: b}
			}
			first := int(ix.bstart[bi])
			a, z := max(lo-first, 0), min(hi-first, b.n)
			if a < z {
				nb, ok := b.nameBytes(a, z)
				if names += nb; !ok || names+29*int64(ix.nents) > MaxTreeBytes {
					return nil, ErrTooBig
				}
				if charge != nil {
					if err := charge(names); err != nil {
						return nil, err
					}
				}
				dirs[d] = append(dirs[d], b.entries(a, z)...)
			}
		}
	}
	g := 0
	for d := range dirs {
		for _, e := range dirs[d] {
			if g >= ix.nents || ix.isDir.Get(g) != e.IsDir() {
				return nil, ErrCorrupt
			}
			g++
		}
	}
	if g != ix.nents {
		return nil, ErrCorrupt
	}
	ids := make([]gitpack.SHA, ix.ndirs)
	child := make([][]int, ix.ndirs)
	next := 1
	for d := range dirs {
		for _, e := range dirs[d] {
			if e.IsDir() {
				if next >= ix.ndirs {
					return nil, ErrCorrupt
				}
				child[d] = append(child[d], next)
				next++
			}
		}
	}
	if next != ix.ndirs {
		return nil, ErrCorrupt
	}
	for d := ix.ndirs - 1; d >= 0; d-- {
		gitOrder(dirs[d])
		ids[d] = gitpack.Hash(gitpack.Tree, TreeBytes(dirs[d]))
	}
	for d := range dirs {
		var k int
		byName := append([]Entry(nil), dirs[d]...)
		sort.Slice(byName, func(a, b int) bool { return byName[a].Name < byName[b].Name })
		for _, e := range byName {
			if e.IsDir() {
				if ids[child[d][k]] != e.ID {
					return nil, ErrCorrupt
				}
				k++
			}
		}
	}
	if ids[0] != root {
		return nil, ErrCorrupt
	}
	trees = make([]Tree, ix.ndirs)
	for d := range dirs {
		trees[d] = Tree{ID: ids[d], Entries: dirs[d]}
	}
	return trees, nil
}
