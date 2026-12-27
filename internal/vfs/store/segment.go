package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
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

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/eintr"
	"go.majorcontext.com/motte/internal/vfs/tel"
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

func (g *segment) release(ctx context.Context) {
	g.once.Do(func() {
		if g.mm != nil {
			_ = syscall.Munmap(g.mm)
		}
		g.closeFile(ctx, true)
	})
}

func (g *segment) closeFile(ctx context.Context, force bool) {
	timedLock(ctx, g.fmu.TryLock, g.fmu.Lock)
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

func (g *segment) file(ctx context.Context) (*os.File, error) {
	timedLock(ctx, g.fmu.TryLock, g.fmu.Lock)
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

// segStore keeps small blobs in append-only segment files. One process owns the directory: it holds a lock on it. A
// record is visible only after its bytes are written, and a sealed segment is immutable with a sidecar index that the
// next start of the process reads.
type segStore struct {
	dir  string
	open atomic.Int64
	lock *os.File

	mu      sync.RWMutex
	sealed  []*segment
	active  *segment
	dropped map[segKey]bool
	seq     int
	id      string
	// follow is set while the store reads the sealed segments of a process that owns the directory. A following store
	// writes nothing in dir: priv, a store of the private directory scratch, takes what it would write. promote ends
	// the state and makes writes go to dir, and priv stays a read-only fallback until Close, which removes scratch.
	follow  bool
	priv    *segStore
	scratch string
	closed  bool
	// noCount keeps the bytes of the store out of Tier2Bytes: they are in a private directory, not in the node cache.
	noCount bool

	verified sync.Map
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

func (h SegHandle) Close() { h.close(context.Background()) }

func (h SegHandle) close(ctx context.Context) {
	if h.seg.refs.Add(-1) != 0 {
		return
	}
	if h.seg.closing.Load() {
		h.seg.release(ctx)
	} else if h.seg.owner != nil {
		h.seg.owner.trim(ctx)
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
		if e.s.following() {
			return nil, fmt.Errorf("store: this process follows the node cache %s and does not own it", dir)
		}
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

// acquireFollower returns the one store of the process for dir, which reads the sealed segments of the process that owns
// dir and keeps what it would write in the private directory scratch, until promote. A second caller shares the store and
// its scratch, and the last release removes scratch.
func acquireFollower(dir, scratch string) (*segStore, error) {
	segRegistry.mu.Lock()
	defer segRegistry.mu.Unlock()
	if e, ok := segRegistry.m[dir]; ok {
		e.n++
		return e.s, nil
	}
	priv, err := openSegStore(filepath.Join(scratch, "seg"))
	if err != nil {
		return nil, err
	}
	priv.noCount = true
	s := &segStore{dir: dir, follow: true, priv: priv, scratch: scratch, dropped: map[segKey]bool{}, id: strconv.Itoa(os.Getpid()) + "-" + strconv.FormatInt(nonce(), 36)}
	_ = s.scan(false)
	segRegistry.m[dir] = &sharedSegs{s, 1}
	return s, nil
}

func (s *segStore) following() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.follow
}

// mode reports whether the store follows, and the private directory of a store that was made to follow.
func (s *segStore) mode(ctx context.Context) (following bool, scratch string) {
	timedLock(ctx, s.mu.TryRLock, s.mu.RLock)
	defer s.mu.RUnlock()
	return s.follow, s.scratch
}

// followingDir reports whether the store of the node cache directory dir is a follower.
func followingDir(dir string) bool {
	segRegistry.mu.Lock()
	defer segRegistry.mu.Unlock()
	e := segRegistry.m[filepath.Join(dir, "seg")]
	return e != nil && e.s.following()
}

// HoldNodeCache makes the process the owner of the node cache directory dir for as long as it runs, and fails when
// another process owns it. The caches of the process on dir share the hold.
func HoldNodeCache(dir string) (release func(), err error) {
	s, err := acquireSegStore(filepath.Join(dir, "seg"))
	if err != nil {
		return nil, err
	}
	return func() { _ = releaseSegStore(s) }, nil
}

// FollowNodeCache lets the process read the sealed segments in the node cache directory dir while another process owns
// it, and keep what it fetches in the private directory scratch. The followed directory is never written, evicted from
// or swept until promote returns nil, which waits for the owner to give the directory up, for at most the time that its
// context allows, and then makes the process the owner.
func FollowNodeCache(dir, scratch string) (promote func(ctx context.Context, exited func(context.Context) error) error, release func(), err error) {
	s, err := acquireFollower(filepath.Join(dir, "seg"), scratch)
	if err != nil {
		return nil, nil, err
	}
	return s.promote, func() { _ = releaseSegStore(s) }, nil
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

// MaintainOptions: a MaxBytes of 0 evicts nothing.
type MaintainOptions struct {
	Every    time.Duration
	MaxBytes int64
	// Dir is the node cache directory that eviction measures.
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
		case <-t.C:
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

var tier2Evictions atomic.Int64

// Tier2Evictions is the number of segments and files that this process evicted from the node cache.
func Tier2Evictions() int64 { return tier2Evictions.Load() }

// EvictTo removes the least recently used sealed segments of the process until Tier2Bytes is at most max, and then the
// oldest files of blobs. A segment or a file that an open blob uses stays readable until the blob is closed, because
// the open file keeps it.
func EvictTo(max int64, dir string) {
	if followingDir(dir) {
		return
	}
	now := time.Now().UnixNano()
	if last, ok := lastEviction.Load(dir); ok && now-last.(int64) < int64(30*time.Second) {
		return
	}
	lastEviction.Store(dir, now)
	total := dirBytes(dir)
	for total > max {
		segRegistry.mu.Lock()
		var oldest *segStore
		var at int64
		for _, e := range segRegistry.m {
			if filepath.Dir(e.s.dir) != dir {
				continue
			}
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
		tier2Written.Add(-evictFiles(dir, total-max))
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
		g.release(context.Background())
	}
	return freed, true
}

// ErrNodeCacheOwned is the error of a store that another process owns.
var ErrNodeCacheOwned = errors.New("another process owns the node cache")

func openSegStore(dir string) (*segStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	if err := eintr.Do(func() error { return syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) }); err != nil {
		_ = lock.Close()
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("store: lock the node cache %s: %w", dir, err)
		}
		return nil, fmt.Errorf("store: %w %s: %w", ErrNodeCacheOwned, dir, err)
	}
	s := &segStore{dir: dir, lock: lock, dropped: map[segKey]bool{}, id: strconv.Itoa(os.Getpid()) + "-" + strconv.FormatInt(nonce(), 36)}
	s.load()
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

// load adopts the sealed segments that an earlier process left, and recovers the segments that it did not seal.
func (s *segStore) load() { _ = s.scan(true) }

func (s *segStore) scan(recoverOpen bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.scanLocked(recoverOpen)
}

// scanLocked adopts the sealed segments of the directory that the store does not hold yet. A sealed segment is
// immutable: its index is written after its last record, and nothing changes the file afterwards except its removal.
// With recoverOpen false it leaves the other segments alone, because their writer may be running. An error is a
// directory that cannot be read, or a segment that cannot be recovered although it exists.
func (s *segStore) scanLocked(recoverOpen bool) error {
	ents, err := os.ReadDir(s.dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	held := map[string]bool{}
	for _, g := range s.sealed {
		held[g.name] = true
	}
	var errs []error
	for _, e := range ents {
		name, ok := strings.CutSuffix(e.Name(), segExt)
		if !ok || held[name] {
			continue
		}
		g, err := s.adopt(name)
		if err != nil && recoverOpen {
			if g, err = s.recover(name); err != nil && !errors.Is(err, fs.ErrNotExist) && !errors.Is(err, errNotSegment) {
				errs = append(errs, fmt.Errorf("recover %s: %w", name, err))
			}
		}
		if err == nil {
			s.sealed = append(s.sealed, g)
			if s.open.Load() > maxOpenSegments {
				s.trimLocked(context.Background())
			}
		}
	}
	return errors.Join(errs...)
}

var errSegClosed = errors.New("store: the segment store is closed")

var errNotSegment = errors.New("store: not a segment")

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
	mm, err := eintr.Value(func() ([]byte, error) {
		return syscall.Mmap(int(xf.Fd()), 0, int(xi.Size()), syscall.PROT_READ, syscall.MAP_SHARED)
	})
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
func (s *segStore) recover(name string) (*segment, error) {
	f, err := os.OpenFile(s.path(name, segExt), os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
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
		return nil, errNotSegment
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
	tmp, err := createTemp(s.dir)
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
	if !s.noCount {
		tier2Written.Add(int64(len(out)))
	}
	return nil
}

// putBlobs appends the blobs that the store lacks to the active segment, one write for each segment that they fill, and
// returns the bytes that it wrote. A blob is visible when the write that holds it has returned.
func (s *segStore) putBlobs(ctx context.Context, items []segBlob) (int64, error) {
	timedLock(ctx, s.mu.TryLock, s.mu.Lock)
	if s.closed {
		s.mu.Unlock()
		return 0, errSegClosed
	}
	if s.follow {
		priv := s.priv
		s.mu.Unlock()
		_, err := priv.putBlobs(ctx, items)
		return 0, err
	}
	defer s.mu.Unlock()
	defer tel.OpTraceFrom(ctx).Since(tel.LocalWrite, time.Now())
	var fresh []segBlob
	seen := map[gitpack.SHA]bool{}
	for _, it := range items {
		if _, ok := s.findLocked(it.sha); !ok && len(it.data) <= SegmentBlobMax && !seen[it.sha] {
			seen[it.sha] = true
			fresh = append(fresh, it)
		}
	}
	var wrote int64
	for len(fresh) > 0 {
		if s.active != nil && s.active.size >= SegmentBytes {
			if err := s.sealLocked(); err != nil {
				return wrote, err
			}
		}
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
	f, err := createTemp(s.dir)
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
	if !s.noCount {
		tier2Written.Add(int64(len(segMagic)))
	}
	s.active = &segment{name: name, owner: s, f: f, size: int64(len(segMagic)), recs: map[gitpack.SHA]segRec{}}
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
	if s.open.Load() > maxOpenSegments {
		s.trimLocked(context.Background())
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

// hasBlob reports whether a segment holds the blob.
func (s *segStore) hasBlob(ctx context.Context, sha gitpack.SHA) bool {
	timedLock(ctx, s.mu.TryRLock, s.mu.RLock)
	_, ok := s.findLocked(sha)
	priv := s.priv
	s.mu.RUnlock()
	return ok || priv != nil && priv.hasBlob(ctx, sha)
}

// openBlob returns the blob of a segment. The first open of a record in this process reads it and checks its checksum, and
// a record that fails is dropped, so the caller fetches the blob again.
func (s *segStore) openBlob(ctx context.Context, sha gitpack.SHA) (SegHandle, bool) {
	timedLock(ctx, s.mu.TryRLock, s.mu.RLock)
	h, ok := s.findLocked(sha)
	if ok {
		h.seg.refs.Add(1)
		h.seg.used.Store(time.Now().UnixNano())
	}
	priv := s.priv
	s.mu.RUnlock()
	if !ok && priv != nil {
		return priv.openBlob(ctx, sha)
	}
	if !ok {
		return SegHandle{}, false
	}
	if h.F == nil {
		f, err := h.seg.file(ctx)
		if err != nil {
			h.close(ctx)
			if errors.Is(err, fs.ErrNotExist) {
				s.forget(ctx, h.seg)
			}
			return SegHandle{}, false
		}
		h.F = f
		defer s.trim(ctx)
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
		h.close(ctx)
		timedLock(ctx, s.mu.TryLock, s.mu.Lock)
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
func (s *segStore) trim(ctx context.Context) {
	if s.open.Load() <= maxOpenSegments {
		return
	}
	timedLock(ctx, s.mu.TryRLock, s.mu.RLock)
	defer s.mu.RUnlock()
	s.trimLocked(ctx)
}

func (s *segStore) trimLocked(ctx context.Context) {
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
		g.closeFile(ctx, false)
	}
}

// forget drops a sealed segment whose file is gone, as a peer evicted it, and releases it when no blob holds it.
func (s *segStore) forget(ctx context.Context, g *segment) {
	timedLock(ctx, s.mu.TryLock, s.mu.Lock)
	defer s.mu.Unlock()
	s.forgetLocked(ctx, g)
}

func (s *segStore) forgetLocked(ctx context.Context, g *segment) {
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
		g.release(ctx)
	}
}

// Close seals the active segment. A segment that a handle still holds closes with its last handle.
func (s *segStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	err := s.sealLocked()
	if a := s.active; a != nil {
		s.sealed = append(s.sealed, a)
		s.active = nil
	}
	for _, g := range s.sealed {
		g.closing.Store(true)
		if g.refs.Load() == 0 {
			g.release(context.Background())
		}
	}
	s.sealed = nil
	if s.priv != nil {
		_ = s.priv.Close()
		s.priv = nil
	}
	if s.scratch != "" {
		_ = os.RemoveAll(s.scratch)
	}
	if s.lock != nil {
		_ = syscall.Flock(int(s.lock.Fd()), syscall.LOCK_UN)
		_ = s.lock.Close()
		s.lock = nil
	}
	return err
}

// promotePoll is how often promote asks for the lock of the directory.
const promotePoll = 20 * time.Millisecond

// promote makes the following store the owner of its directory. It first waits, with exited, for the process that
// owns the directory to end, so that no owner that unlocks at its own pace is racing the scan; then it asks for the lock at once and then every promotePoll,
// until the owner, which gives the lock up only when it ends, has done so or ctx ends; a ctx that has ended gives one
// attempt. With the lock it adopts what the owner sealed since the start and recovers what the owner left open as the
// segments of a dead writer, and holds the store locked until it is done. A close that came first wins: the lock goes
// back. An error leaves the store a follower that holds nothing. After it returns nil the store writes in its
// directory, and the private directory stays a read-only fallback until Close.
func (s *segStore) promote(ctx context.Context, exited func(context.Context) error) error {
	if !s.following() {
		return nil
	}
	if exited != nil {
		if err := exited(ctx); err != nil {
			if ctx.Err() != nil {
				return fmt.Errorf("store: %w %s: %w", ErrNodeCacheOwned, s.dir, err)
			}
			return fmt.Errorf("store: wait for the owner of the node cache %s to end: %w", s.dir, err)
		}
	}
	if err := os.MkdirAll(s.dir, 0o755); err != nil {
		return err
	}
	lock, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	for {
		err = eintr.Do(func() error { return syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) })
		if err == nil {
			break
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			_ = lock.Close()
			return err
		}
		select {
		case <-ctx.Done():
			_ = lock.Close()
			return fmt.Errorf("store: %w %s: %w", ErrNodeCacheOwned, s.dir, ctx.Err())
		case <-time.After(promotePoll):
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || !s.follow {
		_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
		_ = lock.Close()
		if s.closed {
			return errSegClosed
		}
		return nil
	}
	if err := s.scanLocked(true); err != nil {
		_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
		_ = lock.Close()
		return fmt.Errorf("store: take over the node cache %s: %w", s.dir, err)
	}
	s.lock, s.follow = lock, false
	return nil
}
