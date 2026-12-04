package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"io/fs"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/majorcontext/motte/internal/gitpack"
)

const (
	segMagic = "MSEG\x01\x00\x00\x00"
	idxMagic = "MSIX\x01\x00\x00\x00"
	segExt   = ".seg"
	idxExt   = ".idx"
	recHead  = len(gitpack.SHA{}) + 4
	recTail  = 4
	idxRec   = len(gitpack.SHA{}) + 12
	idxHead  = len(idxMagic) + 8
	// SegmentBytes is the size after which a segment is sealed.
	SegmentBytes = 64 << 20
	// SegmentBlobMax is the largest blob that a segment holds.
	SegmentBlobMax = 256 << 10
	// maxOpenSegments is the most sealed segment files that a store keeps open. A segment file is opened again when a
	// read needs it, and a segment that an open blob uses stays open.
	maxOpenSegments = 256
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type verifiedKey struct {
	segKey
	sha gitpack.SHA
}

type segKey struct {
	seg *segment
	off uint32
}

type segRec struct{ off, n, crc uint32 }

type segment struct {
	name  string
	owner *segStore
	fmu   sync.Mutex
	f     *os.File
	// counted tells whether the open count of the store holds f.
	counted bool
	refs    atomic.Int64
	// closing is set by Close: the last handle that goes releases the segment.
	closing atomic.Bool
	once    sync.Once
	used    atomic.Int64
	mm      []byte
	idx     []byte
	size    int64
	recs    map[gitpack.SHA]segRec
}

func (g *segment) release() {
	g.once.Do(func() {
		if g.mm != nil {
			_ = syscall.Munmap(g.mm)
		}
		g.closeFile(true)
	})
}

func (g *segment) closeFile(force bool) {
	g.fmu.Lock()
	defer g.fmu.Unlock()
	if g.f == nil || !force && g.refs.Load() != 0 {
		return
	}
	_ = g.f.Close()
	g.f = nil
	if g.counted {
		g.counted = false
		g.owner.open.Add(-1)
	}
}

func (g *segment) file() (*os.File, error) {
	g.fmu.Lock()
	defer g.fmu.Unlock()
	if g.f == nil {
		f, err := os.Open(g.owner.path(g.name, segExt))
		if err != nil {
			return nil, err
		}
		g.f, g.counted = f, true
		g.owner.open.Add(1)
	}
	return g.f, nil
}

func (g *segment) lookup(sha gitpack.SHA) (segRec, bool) {
	if g.recs != nil {
		r, ok := g.recs[sha]
		return r, ok
	}
	n := len(g.idx) / idxRec
	i := sort.Search(n, func(i int) bool { return bytes.Compare(g.idx[i*idxRec:i*idxRec+len(sha)], sha[:]) >= 0 })
	if i == n || !bytes.Equal(g.idx[i*idxRec:i*idxRec+len(sha)], sha[:]) {
		return segRec{}, false
	}
	b := g.idx[i*idxRec+len(sha):]
	return segRec{binary.BigEndian.Uint32(b), binary.BigEndian.Uint32(b[4:]), binary.BigEndian.Uint32(b[8:])}, true
}

// segStore keeps small blobs in append-only segment files. A segment has one writer, the process that holds its lock.
// A record is visible only after its bytes are written, and a sealed segment is immutable with a sidecar index that
// other processes read.
type segStore struct {
	dir  string
	open atomic.Int64

	mu      sync.RWMutex
	sealed  []*segment
	active  *segment
	known   map[string]bool
	dropped map[segKey]bool
	seq     int
	id      string

	verified sync.Map
	lastScan atomic.Int64
	lastPut  time.Time
}

// refreshDue lists the directory for new sealed segments of other processes, at most once in each second, and reports
// whether it did.
func (s *segStore) refreshDue() bool {
	now := time.Now().UnixNano()
	last := s.lastScan.Load()
	if now-last < int64(time.Second) || !s.lastScan.CompareAndSwap(last, now) {
		return false
	}
	s.Refresh()
	s.lastScan.Store(time.Now().UnixNano())
	return true
}

type segBlob struct {
	sha  gitpack.SHA
	data []byte
}

// SegHandle is an open blob of a segment: the bytes at Off, N long, of F. The file belongs to the store, so a caller
// reads it and never closes it, and calls Close when it is done.
type SegHandle struct {
	F      *os.File
	Off, N int64
	seg    *segment
}

func (h SegHandle) Close() {
	if h.seg.refs.Add(-1) != 0 {
		return
	}
	if h.seg.closing.Load() {
		h.seg.release()
	} else if h.seg.owner != nil {
		h.seg.owner.trim()
	}
}

type sharedSegs struct {
	s *segStore
	n int
}

var segRegistry = struct {
	mu sync.Mutex
	m  map[string]*sharedSegs
}{m: map[string]*sharedSegs{}}

// acquireSegStore returns the one store of the process for dir, so that the caches of the workspaces of a node write
// one active segment and see each other's blobs at once.
func acquireSegStore(dir string) (*segStore, error) {
	segRegistry.mu.Lock()
	defer segRegistry.mu.Unlock()
	if e, ok := segRegistry.m[dir]; ok {
		e.n++
		return e.s, nil
	}
	s, err := openSegStore(dir)
	if err != nil {
		return nil, err
	}
	segRegistry.m[dir] = &sharedSegs{s, 1}
	return s, nil
}

func releaseSegStore(s *segStore) error {
	segRegistry.mu.Lock()
	defer segRegistry.mu.Unlock()
	e := segRegistry.m[s.dir]
	if e == nil || e.s != s {
		return nil
	}
	if e.n--; e.n > 0 {
		return nil
	}
	delete(segRegistry.m, s.dir)
	return s.Close()
}

// SealIdle seals the active segment of each store of the process that no write has touched for idle, so that the other
// processes of the node can read its blobs.
func SealIdle(now time.Time, idle time.Duration) {
	segRegistry.mu.Lock()
	defer segRegistry.mu.Unlock()
	for _, e := range segRegistry.m {
		e.s.sealIdle(now, idle)
	}
}

// MaintainOptions: a MaxBytes of 0 evicts nothing.
type MaintainOptions struct {
	Every, Idle time.Duration
	MaxBytes    int64
	// Dir is the node cache directory that eviction walks, whether or not a workspace has it mounted.
	Dir string
	// EvictAfter, when set, holds the eviction back until it is closed: the size of the cache is known only after the
	// scan of the start.
	EvictAfter <-chan struct{}
}

func Maintain(ctx context.Context, o MaintainOptions) {
	t := time.NewTicker(o.Every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			SealIdle(now, o.Idle)
			PruneAll(now)
			if o.MaxBytes > 0 && evictReady(o.EvictAfter) {
				EvictTo(o.MaxBytes, o.Dir)
			}
		}
	}
}

func evictReady(after <-chan struct{}) bool {
	if after == nil {
		return true
	}
	select {
	case <-after:
		return true
	default:
		return false
	}
}

var lastPrune atomic.Int64

// PruneAll prunes every store of the process, at most once in 30 seconds.
func PruneAll(now time.Time) {
	last := lastPrune.Load()
	if now.UnixNano()-last < int64(30*time.Second) || !lastPrune.CompareAndSwap(last, now.UnixNano()) {
		return
	}
	segRegistry.mu.Lock()
	defer segRegistry.mu.Unlock()
	for _, e := range segRegistry.m {
		e.s.Prune()
	}
}

var tier2Evictions atomic.Int64

// Tier2Evictions is the number of segments and files that this process evicted from the node cache.
func Tier2Evictions() int64 { return tier2Evictions.Load() }

// EvictTo removes the least recently used sealed segments of the process until Tier2Bytes is at most max, and then the
// oldest files of blobs. A segment or a file that an open blob uses stays readable until the blob is closed, because
// the open file keeps it.
func EvictTo(max int64, dir string) {
	now := time.Now().UnixNano()
	if last, ok := lastEviction.Load(dir); ok && now-last.(int64) < int64(30*time.Second) {
		return
	}
	lastEviction.Store(dir, now)
	total := dirBytes(dir)
	registered := false
	for total > max {
		segRegistry.mu.Lock()
		var oldest *segStore
		var at int64
		for _, e := range segRegistry.m {
			if filepath.Dir(e.s.dir) != dir {
				continue
			}
			registered = true
			if u, ok := e.s.oldestUse(); ok && (oldest == nil || u < at) {
				oldest, at = e.s, u
			}
		}
		segRegistry.mu.Unlock()
		if oldest == nil {
			break
		}
		freed, ok := oldest.evictOldest()
		if !ok {
			break
		}
		total -= freed
		tier2Written.Add(-freed)
	}
	if total > max {
		segRegistry.mu.Lock()
		for _, e := range segRegistry.m {
			registered = registered || filepath.Dir(e.s.dir) == dir
		}
		segRegistry.mu.Unlock()
		tier2Written.Add(-evictFiles(dir, total-max, !registered))
	}
}

func (s *segStore) oldestUse() (int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var at int64
	for i, g := range s.sealed {
		if u := g.used.Load(); i == 0 || u < at {
			at = u
		}
	}
	return at, len(s.sealed) > 0
}

// evictOldest removes the sealed segment that was used least recently. It reports false when there is none, and when
// it cannot remove the file of the segment, which then stays a candidate. The file of the segment goes first, so a peer
// that finds the index of a removed segment finds no segment to recover.
func (s *segStore) evictOldest() (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	at := -1
	for i, g := range s.sealed {
		if at < 0 || g.used.Load() < s.sealed[at].used.Load() {
			at = i
		}
	}
	if at < 0 {
		return 0, false
	}
	g := s.sealed[at]
	var freed int64
	if err := os.Remove(s.path(g.name, segExt)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return 0, false
	} else if err == nil {
		freed = g.size
	}
	if err := os.Remove(s.path(g.name, idxExt)); err == nil {
		freed += int64(len(g.mm))
	}
	s.sealed = slices.Delete(s.sealed, at, at+1)
	g.closing.Store(true)
	s.verified.Range(func(k, _ any) bool {
		if k.(verifiedKey).seg == g {
			s.verified.Delete(k)
		}
		return true
	})
	maps.DeleteFunc(s.dropped, func(k segKey, _ bool) bool { return k.seg == g })
	tier2Evictions.Add(1)
	if g.refs.Load() == 0 {
		g.release()
	}
	return freed, true
}

func (s *segStore) sealIdle(now time.Time, idle time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != nil && len(s.active.recs) > 0 && now.Sub(s.lastPut) >= idle {
		_ = s.sealLocked()
	}
}

func openSegStore(dir string) (*segStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &segStore{dir: dir, known: map[string]bool{}, dropped: map[segKey]bool{}, id: strconv.Itoa(os.Getpid()) + "-" + strconv.FormatInt(nonce(), 36)}
	s.Refresh()
	return s, nil
}

func nonce() int64 {
	var b [8]byte
	f, err := os.Open("/dev/urandom")
	if err != nil {
		return int64(os.Getpid())
	}
	defer f.Close()
	_, _ = io.ReadFull(f, b[:])
	return int64(binary.BigEndian.Uint64(b[:]) >> 1)
}

// Refresh adopts the sealed segments that other processes wrote, and recovers the segments of writers that died.
func (s *segStore) Refresh() {
	ents, err := os.ReadDir(s.dir)
	if err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range ents {
		name, ok := strings.CutSuffix(e.Name(), segExt)
		if !ok || s.known[name] || (s.active != nil && s.active.name == name) {
			continue
		}
		g, err := s.adopt(name)
		if err != nil {
			g, err = s.recover(name)
		}
		if err == nil {
			s.known[name] = true
			s.sealed = append(s.sealed, g)
			if s.open.Load() > maxOpenSegments {
				s.trimLocked()
			}
		}
	}
}

func (s *segStore) path(name, ext string) string { return filepath.Join(s.dir, name+ext) }

func (s *segStore) adopt(name string) (*segment, error) {
	fi, err := os.Stat(s.path(name, segExt))
	if err != nil {
		return nil, err
	}
	return s.mapIndex(name, fi.Size())
}

func (s *segStore) mapIndex(name string, size int64) (*segment, error) {
	xf, err := os.Open(s.path(name, idxExt))
	if err != nil {
		return nil, err
	}
	defer xf.Close()
	xi, err := xf.Stat()
	if err != nil {
		return nil, err
	}
	if xi.Size() < int64(idxHead+sha256.Size) {
		return nil, errors.New("store: the segment index is short")
	}
	mm, err := syscall.Mmap(int(xf.Fd()), 0, int(xi.Size()), syscall.PROT_READ, syscall.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	body := mm[:len(mm)-sha256.Size]
	n := int(binary.BigEndian.Uint32(mm[len(idxMagic):]))
	sum := sha256.Sum256(body)
	if string(mm[:len(idxMagic)]) != idxMagic || len(body) != idxHead+n*idxRec || !bytes.Equal(sum[:], mm[len(body):]) {
		_ = syscall.Munmap(mm)
		return nil, errors.New("store: the segment index does not match its checksum")
	}
	g := &segment{name: name, owner: s, mm: mm, idx: body[idxHead:], size: size}
	g.used.Store(time.Now().UnixNano())
	for i := range n {
		b := g.idx[i*idxRec+len(gitpack.SHA{}):]
		off, ln := int64(binary.BigEndian.Uint32(b)), int64(binary.BigEndian.Uint32(b[4:]))
		if off < int64(len(segMagic)+recHead) || ln > SegmentBlobMax || off+ln+recTail > g.size || (i > 0 && bytes.Compare(g.idx[(i-1)*idxRec:(i-1)*idxRec+len(gitpack.SHA{})], g.idx[i*idxRec:i*idxRec+len(gitpack.SHA{})]) >= 0) {
			_ = syscall.Munmap(mm)
			return nil, errors.New("store: the segment index does not describe its segment")
		}
	}
	return g, nil
}

// recover reads a segment that has no valid index, as the writer died before it sealed it: it keeps the whole records
// up to the first one that is short or whose bytes do not hash to its name, cuts the file there and writes the index.
// A segment whose writer lives holds its lock, and recover leaves it.
func (s *segStore) recover(name string) (*segment, error) {
	f, err := os.OpenFile(s.path(name, segExt), os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, err
	}
	defer syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	recs := map[gitpack.SHA]segRec{}
	end := int64(len(segMagic))
	head := make([]byte, len(segMagic))
	if _, err := f.ReadAt(head, 0); err != nil || string(head) != segMagic {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return nil, errors.New("store: not a segment")
	}
	for end+int64(recHead) <= fi.Size() {
		var h [recHead]byte
		if _, err := f.ReadAt(h[:], end); err != nil {
			break
		}
		n := int64(binary.BigEndian.Uint32(h[len(gitpack.SHA{}):]))
		if n > SegmentBlobMax || end+int64(recHead)+n+recTail > min(fi.Size(), math.MaxUint32) {
			break
		}
		buf := make([]byte, n+recTail)
		if _, err := f.ReadAt(buf, end+int64(recHead)); err != nil {
			break
		}
		var sha gitpack.SHA
		copy(sha[:], h[:])
		crc := binary.BigEndian.Uint32(buf[n:])
		if crc32.Checksum(buf[:n], castagnoli) != crc || gitpack.Hash(gitpack.Blob, buf[:n]) != sha {
			break
		}
		recs[sha] = segRec{uint32(end) + uint32(recHead), uint32(n), crc}
		end += int64(recHead) + n + recTail
	}
	if end < fi.Size() {
		if err := f.Truncate(end); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	if err := s.writeIndex(name, recs); err != nil {
		_ = f.Close()
		return nil, err
	}
	g, err := s.mapIndex(name, end)
	if err != nil {
		_ = f.Close()
		return g, err
	}
	g.f, g.counted = f, true
	s.open.Add(1)
	return g, nil
}

func (s *segStore) writeIndex(name string, recs map[gitpack.SHA]segRec) error {
	keys := make([]gitpack.SHA, 0, len(recs))
	for k := range recs {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b gitpack.SHA) int { return bytes.Compare(a[:], b[:]) })
	out := make([]byte, idxHead, idxHead+len(keys)*idxRec+sha256.Size)
	copy(out, idxMagic)
	binary.BigEndian.PutUint32(out[len(idxMagic):], uint32(len(keys)))
	for _, k := range keys {
		r := recs[k]
		out = append(out, k[:]...)
		out = binary.BigEndian.AppendUint32(out, r.off)
		out = binary.BigEndian.AppendUint32(out, r.n)
		out = binary.BigEndian.AppendUint32(out, r.crc)
	}
	sum := sha256.Sum256(out)
	out = append(out, sum[:]...)
	tmp, err := createLockedTemp(s.dir)
	if err != nil {
		return err
	}
	defer tmp.Close()
	if _, err := tmp.Write(out); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := os.Rename(tmp.Name(), s.path(name, idxExt)); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	tier2Written.Add(int64(len(out)))
	return nil
}

// Put appends the blobs that the store lacks to the active segment, one write for each segment that they fill, and
// returns the bytes that it wrote. A blob is visible when the write that holds it has returned.
func (s *segStore) Put(items []segBlob) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var fresh []segBlob
	seen := map[gitpack.SHA]bool{}
	for _, it := range items {
		if _, ok := s.findLocked(it.sha); !ok && len(it.data) <= SegmentBlobMax && !seen[it.sha] {
			seen[it.sha] = true
			fresh = append(fresh, it)
		}
	}
	s.lastPut = time.Now()
	var wrote int64
	for len(fresh) > 0 {
		if s.active == nil {
			if err := s.startLocked(); err != nil {
				return wrote, err
			}
		}
		a := s.active
		var buf []byte
		added := map[gitpack.SHA]segRec{}
		k := 0
		for ; k < len(fresh) && (k == 0 || a.size+int64(len(buf)) < SegmentBytes); k++ {
			it := fresh[k]
			crc := crc32.Checksum(it.data, castagnoli)
			buf = append(buf, it.sha[:]...)
			buf = binary.BigEndian.AppendUint32(buf, uint32(len(it.data)))
			added[it.sha] = segRec{uint32(a.size) + uint32(len(buf)), uint32(len(it.data)), crc}
			buf = append(buf, it.data...)
			buf = binary.BigEndian.AppendUint32(buf, crc)
		}
		if _, err := a.f.WriteAt(buf, a.size); err != nil {
			_ = a.f.Truncate(a.size)
			return wrote, err
		}
		a.size += int64(len(buf))
		wrote += int64(len(buf))
		for key, r := range added {
			a.recs[key] = r
		}
		fresh = fresh[k:]
		if a.size >= SegmentBytes {
			if err := s.sealLocked(); err != nil {
				return wrote, err
			}
		}
	}
	return wrote, nil
}

func (s *segStore) startLocked() error {
	s.seq++
	name := s.id + "-" + strconv.Itoa(s.seq)
	f, err := createLockedTemp(s.dir)
	if err != nil {
		return err
	}
	if _, err := f.Write([]byte(segMagic)); err != nil {
		_ = os.Remove(f.Name())
		_ = f.Close()
		return err
	}
	if err := os.Rename(f.Name(), s.path(name, segExt)); err != nil {
		_ = os.Remove(f.Name())
		_ = f.Close()
		return err
	}
	tier2Written.Add(int64(len(segMagic)))
	s.active = &segment{name: name, owner: s, f: f, size: int64(len(segMagic)), recs: map[gitpack.SHA]segRec{}}
	s.known[name] = true
	return nil
}

func (s *segStore) sealLocked() error {
	a := s.active
	if a == nil {
		return nil
	}
	if err := s.writeIndex(a.name, a.recs); err != nil {
		return err
	}
	g, err := s.mapIndex(a.name, a.size)
	if err != nil {
		return err
	}
	a.fmu.Lock()
	a.counted = true
	a.fmu.Unlock()
	s.open.Add(1)
	a.mm, a.idx, a.recs = g.mm, g.idx, nil
	a.used.Store(time.Now().UnixNano())
	s.sealed = append(s.sealed, a)
	s.active = nil
	_ = syscall.Flock(int(a.f.Fd()), syscall.LOCK_UN)
	if s.open.Load() > maxOpenSegments {
		s.trimLocked()
	}
	return nil
}

func (s *segStore) Seal() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sealLocked()
}

func (s *segStore) findLocked(sha gitpack.SHA) (SegHandle, bool) {
	if a := s.active; a != nil {
		if r, ok := a.recs[sha]; ok && !s.dropped[segKey{a, r.off}] {
			return SegHandle{F: a.f, Off: int64(r.off), N: int64(r.n), seg: a}, true
		}
	}
	for i := len(s.sealed) - 1; i >= 0; i-- {
		g := s.sealed[i]
		if r, ok := g.lookup(sha); ok && !s.dropped[segKey{g, r.off}] {
			return SegHandle{Off: int64(r.off), N: int64(r.n), seg: g}, true
		}
	}
	return SegHandle{}, false
}

// Has reports whether a segment holds the blob.
func (s *segStore) Has(sha gitpack.SHA) bool {
	s.mu.RLock()
	_, ok := s.findLocked(sha)
	s.mu.RUnlock()
	return ok
}

// Open returns the blob of a segment. The first open of a record in this process reads it and checks its checksum, and
// a record that fails is dropped, so the caller fetches the blob again.
func (s *segStore) Open(sha gitpack.SHA) (SegHandle, bool) {
	s.mu.RLock()
	h, ok := s.findLocked(sha)
	if ok {
		h.seg.refs.Add(1)
		h.seg.used.Store(time.Now().UnixNano())
	}
	s.mu.RUnlock()
	if !ok {
		return SegHandle{}, false
	}
	if h.F == nil {
		f, err := h.seg.file()
		if err != nil {
			h.Close()
			if errors.Is(err, fs.ErrNotExist) {
				s.forget(h.seg)
			}
			return SegHandle{}, false
		}
		h.F = f
		defer s.trim()
	}
	k := segKey{h.seg, uint32(h.Off)}
	vk := verifiedKey{k, sha}
	if _, done := s.verified.Load(vk); done {
		return h, true
	}
	buf := make([]byte, h.N+recTail)
	var bad bool
	if _, err := h.F.ReadAt(buf, h.Off); err != nil {
		bad = true
	} else if crc32.Checksum(buf[:h.N], castagnoli) != binary.BigEndian.Uint32(buf[h.N:]) || gitpack.Hash(gitpack.Blob, buf[:h.N]) != sha {
		bad = true
	}
	if bad {
		h.Close()
		s.mu.Lock()
		if !h.seg.closing.Load() {
			s.dropped[k] = true
		}
		s.mu.Unlock()
		return SegHandle{}, false
	}
	s.verified.Store(vk, struct{}{})
	if h.seg.closing.Load() {
		s.verified.Delete(vk)
	}
	return h, true
}

// trim closes the files of the sealed segments that no blob uses, the least recently used first, while the store has
// more than maxOpenSegments files open.
func (s *segStore) trim() {
	if s.open.Load() <= maxOpenSegments {
		return
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	s.trimLocked()
}

func (s *segStore) trimLocked() {
	var idle []*segment
	for _, g := range s.sealed {
		if g.refs.Load() == 0 {
			idle = append(idle, g)
		}
	}
	slices.SortFunc(idle, func(a, b *segment) int { return int(a.used.Load() - b.used.Load()) })
	for _, g := range idle {
		if s.open.Load() <= maxOpenSegments {
			return
		}
		g.closeFile(false)
	}
}

// forget drops a sealed segment whose file is gone, as a peer evicted it, and releases it when no blob holds it.
func (s *segStore) forget(g *segment) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.forgetLocked(g)
}

func (s *segStore) forgetLocked(g *segment) {
	i := slices.Index(s.sealed, g)
	if i < 0 {
		return
	}
	s.sealed = slices.Delete(s.sealed, i, i+1)
	g.closing.Store(true)
	s.verified.Range(func(k, _ any) bool {
		if k.(verifiedKey).seg == g {
			s.verified.Delete(k)
		}
		return true
	})
	maps.DeleteFunc(s.dropped, func(k segKey, _ bool) bool { return k.seg == g })
	if g.refs.Load() == 0 {
		g.release()
	}
}

// Prune forgets the sealed segments whose files another process removed.
func (s *segStore) Prune() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, g := range slices.Clone(s.sealed) {
		if _, err := os.Stat(s.path(g.name, segExt)); errors.Is(err, fs.ErrNotExist) {
			s.forgetLocked(g)
		}
	}
}

// Close seals the active segment. A segment that a handle still holds closes with its last handle.
func (s *segStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.sealLocked()
	if a := s.active; a != nil {
		s.sealed = append(s.sealed, a)
		s.active = nil
	}
	for _, g := range s.sealed {
		g.closing.Store(true)
		if g.refs.Load() == 0 {
			g.release()
		}
	}
	s.sealed = nil
	return err
}
