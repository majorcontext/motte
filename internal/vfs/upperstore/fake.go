package upperstore

import (
	"errors"
	"io"
	"io/fs"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"
)

// CrashMode says what a crash of FakeDisk keeps of the state that no flush made durable.
type CrashMode int

const (
	// KeepAll is a kill of the process: the OS still holds every written byte and entry.
	KeepAll CrashMode = iota
	// DropUnflushed is a power loss that keeps only flushed state.
	DropUnflushed
	// RandomSubset is a power loss that also keeps a seeded random subset of the unflushed state.
	RandomSubset
)

// ErrCrashed is the answer of every call of FakeDisk between a crash and Restart.
var ErrCrashed = errors.New("upperstore: fake disk crashed")

const (
	pointTorn  = "mid-write"
	rootFakeFS = "/"
	rootDirID  = -1
)

// FakeDisk is an in-memory Disk. For each file and directory it keeps the state that a flush made durable
// apart from the live state, as F_FULLFSYNC does.
type FakeDisk struct {
	mu          sync.Mutex
	nextIno     int
	gen         int
	inodes      map[int]*fakeInode
	dirs        map[int]*fakeDir
	nextDir     int
	locks       map[string]bool
	crashed     bool
	armed       int
	mode        CrashMode
	seed        int64
	hits        []string
	fine        bool
	open        int
	syncErr     error
	syncPath    string
	openErr     error
	openMatch   string
	createErr   error
	createMatch string
	hook        func(string)
}

type fakeInode struct {
	live, durable []byte
	ops           []fakeOp
}

type fakeOp struct {
	off   int64
	data  []byte
	trunc bool
}

type fakeDir struct{ live, durable map[string]int }

// NewFakeDisk returns an empty disk with a root directory.
func NewFakeDisk() *FakeDisk {
	d := &FakeDisk{inodes: map[int]*fakeInode{}, dirs: map[int]*fakeDir{}, nextDir: rootDirID, locks: map[string]bool{}}
	d.dirs[rootDirID] = &fakeDir{live: map[string]int{}, durable: map[string]int{}}
	return d
}

func (o fakeOp) apply(b []byte) []byte {
	if o.trunc {
		return resize(b, o.off)
	}
	if end := o.off + int64(len(o.data)); end > int64(len(b)) {
		b = resize(b, end)
	}
	copy(b[o.off:], o.data)
	return b
}

func resize(b []byte, n int64) []byte {
	if n <= int64(len(b)) {
		return b[:n]
	}
	return append(b, make([]byte, n-int64(len(b)))...)
}

// CrashAt arms a crash at the nth call of Point, or of the torn write inside a WriteAt, counted from the call.
func (d *FakeDisk) CrashAt(n int, mode CrashMode, seed int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.armed, d.mode, d.seed = len(d.hits)+n, mode, seed
}

// Crash stops the disk at once.
func (d *FakeDisk) Crash(mode CrashMode, seed int64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.crashLocked(mode, seed)
}

// Hits lists the names of the points that were passed, in order.
func (d *FakeDisk) Hits() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.hits)
}

// Restart makes the disk usable after a crash. It frees the locks and invalidates every open file.
func (d *FakeDisk) Restart() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.crashed, d.armed = false, 0
	d.locks = map[string]bool{}
	d.gen++
}

// SetFineTear makes a WriteAt stop at more places: inside a record header, at each 512-byte sector of a small
// write, and one byte before its end. The default is the middle only.
func (d *FakeDisk) SetFineTear(on bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.fine = on
}

// Hook sets a function that Point calls, without the disk lock, after it counts a point that did not crash.
func (d *FakeDisk) Hook(f func(name string)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.hook = f
}

func (d *FakeDisk) Point(name string) error {
	d.mu.Lock()
	err := d.hitLocked(name)
	hook := d.hook
	d.mu.Unlock()
	if err == nil && hook != nil {
		hook(name)
	}
	return err
}

func (d *FakeDisk) hitLocked(name string) error {
	if d.crashed {
		return ErrCrashed
	}
	d.hits = append(d.hits, name)
	if d.armed > 0 && len(d.hits) == d.armed {
		d.crashLocked(d.mode, d.seed)
		return ErrCrashed
	}
	return nil
}

func (d *FakeDisk) crashLocked(mode CrashMode, seed int64) {
	d.crashed = true
	rnd := rand.New(rand.NewPCG(uint64(seed), 7))
	if mode == KeepAll {
		return
	}
	for _, id := range slices.Sorted(maps.Keys(d.dirs)) {
		dir := d.dirs[id]
		for _, n := range slices.Sorted(maps.Keys(mergeNames(dir.live, dir.durable))) {
			src := dir.durable
			if mode == RandomSubset && rnd.IntN(2) == 0 {
				src = dir.live
			}
			if ino, ok := src[n]; ok {
				dir.live[n] = ino
			} else {
				delete(dir.live, n)
			}
		}
		dir.durable = maps.Clone(dir.live)
	}
	for _, ino := range slices.Sorted(maps.Keys(d.inodes)) {
		in := d.inodes[ino]
		b := slices.Clone(in.durable)
		for _, op := range in.ops {
			if mode == DropUnflushed || rnd.IntN(2) == 0 {
				continue
			}
			b = op.apply(b)
		}
		in.live, in.durable, in.ops = b, slices.Clone(b), nil
	}
}

func mergeNames(a, b map[string]int) map[string]bool {
	out := map[string]bool{}
	for n := range a {
		out[n] = true
	}
	for n := range b {
		out[n] = true
	}
	return out
}

// dirLocked finds a directory by walking the live entries from the root.
func (d *FakeDisk) dirLocked(path string) (*fakeDir, error) {
	if d.crashed {
		return nil, ErrCrashed
	}
	cur := d.dirs[rootDirID]
	for _, name := range strings.FieldsFunc(filepath.ToSlash(path), func(r rune) bool { return r == '/' }) {
		id, ok := cur.live[name]
		if !ok || id >= 0 {
			return nil, fs.ErrNotExist
		}
		cur = d.dirs[id]
	}
	return cur, nil
}

func (d *FakeDisk) MkdirAll(path string) error {
	path = filepath.Clean(path)
	if _, err := d.dirLockedLocking(path); err == nil || errors.Is(err, ErrCrashed) {
		return err
	}
	if err := d.MkdirAll(filepath.Dir(path)); err != nil {
		return err
	}
	return d.Mkdir(path)
}

func (d *FakeDisk) dirLockedLocking(path string) (*fakeDir, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dirLocked(path)
}

func (d *FakeDisk) Mkdir(path string) error {
	path = filepath.Clean(path)
	d.mu.Lock()
	defer d.mu.Unlock()
	parent, err := d.dirLocked(filepath.Dir(path))
	if err != nil {
		return err
	}
	name := filepath.Base(path)
	if _, ok := parent.live[name]; ok {
		return fs.ErrExist
	}
	d.nextDir--
	parent.live[name] = d.nextDir
	d.dirs[d.nextDir] = &fakeDir{live: map[string]int{}, durable: map[string]int{}}
	return nil
}

func (d *FakeDisk) Create(path string) (File, error) {
	path = filepath.Clean(path)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.createErr != nil && strings.Contains(path, d.createMatch) {
		return nil, d.createErr
	}
	parent, err := d.dirLocked(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	name := filepath.Base(path)
	if _, ok := parent.live[name]; ok {
		return nil, fs.ErrExist
	}
	return d.newFileLocked(parent, name), nil
}

func (d *FakeDisk) newFileLocked(parent *fakeDir, name string) *fakeFile {
	d.nextIno++
	d.inodes[d.nextIno] = &fakeInode{}
	parent.live[name] = d.nextIno
	d.open++
	return &fakeFile{d: d, ino: d.nextIno, gen: d.gen}
}

func (d *FakeDisk) Open(path string) (File, error) {
	path = filepath.Clean(path)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.openErr != nil && strings.Contains(path, d.openMatch) {
		return nil, d.openErr
	}
	parent, err := d.dirLocked(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	ino, ok := parent.live[filepath.Base(path)]
	if !ok || ino < 0 {
		return nil, fs.ErrNotExist
	}
	d.open++
	return &fakeFile{d: d, ino: ino, gen: d.gen}, nil
}

func (d *FakeDisk) Rename(oldPath, newPath string) error {
	oldPath, newPath = filepath.Clean(oldPath), filepath.Clean(newPath)
	d.mu.Lock()
	defer d.mu.Unlock()
	from, err := d.dirLocked(filepath.Dir(oldPath))
	if err != nil {
		return err
	}
	to, err := d.dirLocked(filepath.Dir(newPath))
	if err != nil {
		return err
	}
	ino, ok := from.live[filepath.Base(oldPath)]
	if !ok || ino < 0 {
		return fs.ErrNotExist
	}
	delete(from.live, filepath.Base(oldPath))
	to.live[filepath.Base(newPath)] = ino
	return nil
}

func (d *FakeDisk) Remove(path string) error {
	path = filepath.Clean(path)
	d.mu.Lock()
	defer d.mu.Unlock()
	parent, err := d.dirLocked(filepath.Dir(path))
	if err != nil {
		return err
	}
	name := filepath.Base(path)
	ino, ok := parent.live[name]
	if !ok {
		return fs.ErrNotExist
	}
	if ino < 0 {
		if len(d.dirs[ino].live) > 0 {
			return errors.New("directory not empty")
		}
	}
	delete(parent.live, name)
	return nil
}

func (d *FakeDisk) ReadDir(path string) ([]Entry, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	dir, err := d.dirLocked(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	var out []Entry
	for _, n := range slices.Sorted(maps.Keys(dir.live)) {
		out = append(out, Entry{Name: n, Dir: dir.live[n] < 0})
	}
	return out, nil
}

func (d *FakeDisk) SyncDir(path string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.syncErr != nil && filepath.Clean(path) == d.syncPath {
		return d.syncErr
	}
	dir, err := d.dirLocked(filepath.Clean(path))
	if err != nil {
		return err
	}
	dir.durable = maps.Clone(dir.live)
	return nil
}

func (d *FakeDisk) Lock(path string) (io.Closer, error) {
	path = filepath.Clean(path)
	d.mu.Lock()
	defer d.mu.Unlock()
	parent, err := d.dirLocked(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	if d.locks[path] {
		return nil, errors.New("upper store is held by another daemon")
	}
	if _, ok := parent.live[filepath.Base(path)]; !ok {
		d.newFileLocked(parent, filepath.Base(path))
		d.open--
	}
	d.locks[path] = true
	gen := d.gen
	return closerFunc(func() error {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.gen == gen {
			delete(d.locks, path)
		}
		return nil
	}), nil
}

type closerFunc func() error

func (f closerFunc) Close() error { return f() }

type fakeFile struct {
	d      *FakeDisk
	ino    int
	gen    int
	closed bool
}

func (f *fakeFile) inode() (*fakeInode, error) {
	if f.d.crashed || f.gen != f.d.gen {
		return nil, ErrCrashed
	}
	if f.closed {
		return nil, fs.ErrClosed
	}
	return f.d.inodes[f.ino], nil
}

func (f *fakeFile) ReadAt(p []byte, off int64) (int, error) {
	f.d.mu.Lock()
	defer f.d.mu.Unlock()
	in, err := f.inode()
	if err != nil {
		return 0, err
	}
	if off >= int64(len(in.live)) {
		return 0, io.EOF
	}
	n := copy(p, in.live[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (f *fakeFile) WriteAt(p []byte, off int64) (int, error) {
	f.d.mu.Lock()
	defer f.d.mu.Unlock()
	in, err := f.inode()
	if err != nil {
		return 0, err
	}
	prev := 0
	for _, at := range append(f.d.tears(len(p)), len(p)) {
		in.do(fakeOp{off: off + int64(prev), data: slices.Clone(p[prev:at])})
		if at < len(p) {
			if err := f.d.hitLocked(pointTorn); err != nil {
				return at, err
			}
		}
		prev = at
	}
	return len(p), nil
}

// tears lists the offsets inside a write of n bytes where the disk may stop.
func (d *FakeDisk) tears(n int) []int {
	cand := []int{n / 2}
	if d.fine {
		cand = []int{1, recHeader - 1, recHeader, recHeader + 1, n / 2, n - 1}
		for at := 512; n <= 4096 && at < n; at += 512 {
			cand = append(cand, at)
		}
	}
	slices.Sort(cand)
	return slices.DeleteFunc(slices.Compact(cand), func(at int) bool { return at <= 0 || at >= n })
}

func (in *fakeInode) do(op fakeOp) {
	in.live = op.apply(in.live)
	in.ops = append(in.ops, op)
}

func (f *fakeFile) Truncate(size int64) error {
	f.d.mu.Lock()
	defer f.d.mu.Unlock()
	in, err := f.inode()
	if err == nil {
		in.do(fakeOp{off: size, trunc: true})
	}
	return err
}

func (f *fakeFile) Sync() error {
	f.d.mu.Lock()
	defer f.d.mu.Unlock()
	in, err := f.inode()
	if err == nil {
		in.durable, in.ops = slices.Clone(in.live), nil
	}
	return err
}

func (f *fakeFile) Size() (int64, error) {
	f.d.mu.Lock()
	defer f.d.mu.Unlock()
	in, err := f.inode()
	if err != nil {
		return 0, err
	}
	return int64(len(in.live)), nil
}

func (f *fakeFile) Close() error {
	f.d.mu.Lock()
	defer f.d.mu.Unlock()
	if !f.closed {
		f.closed = true
		f.d.open--
	}
	return nil
}

// OpenFiles counts the files that were opened or created and not closed.
func (d *FakeDisk) OpenFiles() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.open
}

// FailOpen makes Open fail with err for a path that contains match, until it is called with a nil err.
func (d *FakeDisk) FailOpen(match string, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.openErr, d.openMatch = err, match
}

// FailCreate makes Create fail with err for a path that contains match, until it is called with a nil err.
func (d *FakeDisk) FailCreate(match string, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.createErr, d.createMatch = err, match
}

// FailSyncDir makes SyncDir fail with err for the path, until it is called with a nil err.
func (d *FakeDisk) FailSyncDir(path string, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.syncErr, d.syncPath = err, filepath.Clean(path)
}
