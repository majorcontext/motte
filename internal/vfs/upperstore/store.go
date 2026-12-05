package upperstore

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/internal/clock"
)

// RootUnode is the unode of the root directory.
const RootUnode = 1

const (
	flushInterval = 200 * time.Millisecond
	// maxOpenVersions bounds the version files that wait open for a flush.
	maxOpenVersions = 64
	defaultLimit    = 64 << 20

	defaultCheckpointBytes   = 64 << 20
	defaultCheckpointRecords = 200000
)

var (
	ErrDirGone  = fmt.Errorf("upperstore: directory removed: %w", fs.ErrNotExist)
	ErrNotDir   = errors.New("upperstore: not a directory")
	ErrNotFile  = errors.New("upperstore: not a regular file")
	ErrNotEmpty = errors.New("upperstore: directory not empty")
	ErrInvalid  = errors.New("upperstore: invalid argument")
	ErrTooBig   = errors.New("upperstore: name, path or value too long")
	ErrCorrupt  = errors.New("upperstore: the journal does not continue from the recovery state")
)

const (
	maxName  = 255
	maxPath  = 4096
	maxXattr = 1 << 20
	// MaxFileSize is the largest file that the store holds, the limit of the shim.
	MaxFileSize = 256 << 20
)

// Base serves the blobs of the base tree to the store.
type Base interface {
	Blob(origin string) (Blob, error)
}

// Blob is one base file.
type Blob interface {
	io.ReaderAt
	io.Closer
	Size() int64
}

// Options configures Open. Disk, Dir, BaseCommit and Boot are required.
type Options struct {
	Disk       Disk
	Dir        string
	Base       Base
	BaseCommit string
	// Root is the state directory: Dir and every directory between Dir and Root are made durable at Open.
	// The default is the parent of Dir.
	Root string
	// Boot names this daemon process; it is the first half of the token.
	Boot  string
	Clock clock.Clock
	// SegmentLimit is the size at which the next operation starts a new segment. The default is 64 MiB.
	SegmentLimit int64
	// MaxOpenVersions is the count of new version files that wait open for a flush. The default is 64.
	MaxOpenVersions int
	// CheckpointBytes and CheckpointRecords are the journal size and the record count above the recovery
	// snapshot that start a background checkpoint. The defaults are 64 MiB and 200,000.
	CheckpointBytes   int64
	CheckpointRecords int
}

type segment struct {
	id   uint64
	f    File
	size int64
}

type errBox struct{ err error }

// Store is the upper store of one workspace.
type Store struct {
	o           Options
	root        string
	disk        Disk
	clk         clock.Clock
	limit       int64
	maxVersions int
	// flushing is set from the capture of a flush to the end of its segment sync. A copy-up that is logged meanwhile
	// makes its files durable at once, because that sync can make its record durable.
	flushing  atomic.Bool
	ckBytes   int64
	ckRecords int
	lock      io.Closer
	failed    atomic.Pointer[errBox]

	mu       sync.RWMutex
	ix       *index
	seg      *segment
	pending  pending
	timer    *quartz.Timer
	timerSet bool
	closed   bool

	flushMu sync.Mutex
	segMu   sync.Mutex
	files   map[uint64]File

	ckpt    chan struct{}
	delMu   sync.Mutex
	junk    []string
	jbytes  int64
	auto    bool
	bg      sync.WaitGroup
	bgErr   error
	bgFails int
	retryAt time.Time
	rec     recovery
	copyups map[string]uint64
	refs    refs
}

func (s *Store) path(parts ...string) string {
	return filepath.Join(append([]string{s.o.Dir}, parts...)...)
}

// Open locks the upper directory, replays its journal and starts a new epoch.
func Open(o Options) (*Store, error) {
	if len(o.Boot) > maxName {
		return nil, ErrTooBig
	}
	root := cmp.Or(o.Root, filepath.Dir(o.Dir))
	if rel, err := filepath.Rel(root, o.Dir); err != nil || rel == "." || strings.HasPrefix(rel, "..") {
		return nil, fmt.Errorf("%w: Root must be a proper ancestor of Dir", ErrInvalid)
	}
	if o.Disk == nil || o.Dir == "" || o.BaseCommit == "" || o.Boot == "" {
		return nil, fmt.Errorf("%w: Disk, Dir, BaseCommit and Boot are required", ErrInvalid)
	}
	s := &Store{o: o, root: root, disk: o.Disk, clk: clock.Or(o.Clock), limit: o.SegmentLimit, maxVersions: cmp.Or(o.MaxOpenVersions, maxOpenVersions), files: map[uint64]File{},
		ckpt: make(chan struct{}, 1), copyups: map[string]uint64{}}
	if s.limit <= 0 {
		s.limit = defaultLimit
	}
	s.ckBytes, s.ckRecords = cmp.Or(o.CheckpointBytes, int64(defaultCheckpointBytes)), cmp.Or(o.CheckpointRecords, defaultCheckpointRecords)
	s.ix = newIndex(s.baseSize)
	if err := s.makeAncestors(o.Dir); err != nil {
		return nil, err
	}
	var err error
	if s.lock, err = s.disk.Lock(s.path("lock")); err != nil {
		return nil, err
	}
	if err = s.initDirs(); err == nil {
		err = s.replay()
	}
	if err == nil {
		err = s.syncAdopted()
	}
	if err == nil {
		s.mu.Lock()
		err = s.commit([]payload{epochP{Boot: o.Boot}})
		s.mu.Unlock()
	}
	if err != nil {
		s.closeFiles()
		s.lock.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) baseSize(origin string) (int64, error) {
	if s.o.Base == nil {
		return 0, fmt.Errorf("%w: no base tree", ErrInvalid)
	}
	b, err := s.o.Base.Blob(origin)
	if err != nil {
		return 0, err
	}
	defer b.Close()
	return b.Size(), nil
}

func (s *Store) fail(err error) error {
	s.failed.CompareAndSwap(nil, &errBox{err})
	return err
}

func (s *Store) failure() error {
	if b := s.failed.Load(); b != nil {
		return b.err
	}
	return nil
}

// Seq is the sequence of the last record. Token is the change token: the boot ID of this process and Seq.
func (s *Store) Seq() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.ix.seq
}

func (s *Store) Token() string { return fmt.Sprintf("%s:%d", s.o.Boot, s.Seq()) }

// Close refuses new mutations, flushes, and only when the flush succeeds closes the files and releases the lock. A
// failed flush releases nothing and the store keeps refusing mutations; the failure is kept, so a later Close fails
// the same way. It leaves the data on disk.
func (s *Store) Close() error {
	s.mu.Lock()
	s.closed = true
	if s.timer != nil {
		s.timer.Stop()
	}
	s.mu.Unlock()
	s.bg.Wait()
	s.ckpt <- struct{}{}
	defer func() { <-s.ckpt }()
	if err := s.Flush(); err != nil {
		return err
	}
	s.closeFiles()
	return s.lock.Close()
}

func (s *Store) closeFiles() {
	s.segMu.Lock()
	defer s.segMu.Unlock()
	for id, f := range s.files {
		f.Close()
		delete(s.files, id)
	}
}

func isExist(err error) bool { return errors.Is(err, fs.ErrExist) }

// Pin keeps a node alive for a caller that holds it open. A pinned node that Remove or Rename detaches stays
// readable and writable until the last Unpin; nothing of it survives a restart.
func (s *Store) Pin(unode uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.ix.nodes[unode]
	if n == nil {
		return fs.ErrNotExist
	}
	n.pins++
	return nil
}

func (s *Store) Unpin(unode uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.ix.nodes[unode]
	if n == nil || n.pins == 0 {
		return ErrInvalid
	}
	if n.pins--; n.pins == 0 && n.detached {
		delete(s.ix.nodes, unode)
	}
	return nil
}

var ErrClosed = errors.New("upperstore: store is closed")

// makeAncestors creates dir and each missing ancestor, and syncs the parent of each directory that it makes.
func (s *Store) makeAncestors(dir string) error {
	var missing []string
	for p := dir; ; p = filepath.Dir(p) {
		if _, err := s.disk.ReadDir(p); err == nil || p == filepath.Dir(p) {
			break
		} else if !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		missing = append(missing, p)
	}
	for _, p := range slices.Backward(missing) {
		if err := s.disk.Mkdir(p); err != nil && !isExist(err) {
			return err
		}
		if err := s.disk.SyncDir(filepath.Dir(p)); err != nil {
			return err
		}
	}
	return nil
}

// pathDirs lists Dir and each directory above it up to and including Root.
func (s *Store) pathDirs() []string {
	var out []string
	for p := s.o.Dir; ; p = filepath.Dir(p) {
		out = append(out, p)
		if p == s.root || p == filepath.Dir(p) {
			return out
		}
	}
}

// Health returns the error of the last checkpoint, or nil when the last one succeeded.
func (s *Store) Health() error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.bgErr
}
