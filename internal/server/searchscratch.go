package server

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"github.com/majorcontext/motte/mtsx"
)

const (
	defaultScratchBytes = 2 << 30
	scratchPrefix       = "motte-search-"
	scratchInit         = ".motte-search-init-"
	scratchLock         = ".lock"
	scratchOrphanAge    = time.Minute
	scratchAttempts     = 3
)

var (
	errScratchSpace = errors.New("server: the scratch directory has less free space than one search job may use")
	errScratchFull  = errors.New("server: the search job wrote more scratch bytes than its cap")
)

// scratchRoot holds the scratch directory of this process under root, locked for the life of the process, so that
// another process that sweeps the stale directories of root never removes it.
type scratchRoot struct {
	root   string
	bytes  int64
	free   func(dir string) (int64, error)
	made   atomic.Int64
	live   atomic.Int64
	locked func()
	named  func(init string) string

	once sync.Once
	dir  string
	lock *os.File
	err  error
}

func newScratchRoot(root string, bytes int64) *scratchRoot {
	if root == "" {
		root = os.TempDir()
	}
	if bytes <= 0 {
		bytes = defaultScratchBytes
	}
	return &scratchRoot{root: root, bytes: bytes, free: freeBytes}
}

func freeBytes(dir string) (int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, err
	}
	return int64(st.Bavail) * int64(st.Bsize), nil
}

// open makes the directory of the process under a name that a sweep only removes when its lock is free and it is old,
// locks it, and only then renames it to its swept name, so a sweep never finds a directory of a live process unlocked.
// The root owns the swept name only after the rename succeeds, so a rename onto a directory of another process, which
// fails, never makes this root remove that directory.
func (r *scratchRoot) open() error {
	r.once.Do(func() {
		if r.err = os.MkdirAll(r.root, 0o700); r.err != nil {
			return
		}
		for range scratchAttempts {
			if r.err = r.publish(); r.err == nil {
				return
			}
		}
	})
	return r.err
}

func (r *scratchRoot) publish() error {
	init, err := os.MkdirTemp(r.root, scratchInit)
	if err != nil {
		return err
	}
	lock, err := os.OpenFile(filepath.Join(init, scratchLock), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		_ = os.RemoveAll(init)
		return err
	}
	if r.locked != nil {
		r.locked()
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = lock.Close()
		_ = os.RemoveAll(init)
		return err
	}
	dir := r.name(init)
	if err := os.Rename(init, dir); err != nil {
		_ = os.RemoveAll(init)
		_ = lock.Close()
		return err
	}
	r.dir, r.lock = dir, lock
	return nil
}

func (r *scratchRoot) name(init string) string {
	if r.named != nil {
		return r.named(init)
	}
	return filepath.Join(r.root, scratchPrefix+strings.TrimPrefix(filepath.Base(init), scratchInit))
}

func (r *scratchRoot) sweep() {
	entries, err := os.ReadDir(r.root)
	if err != nil {
		return
	}
	for _, e := range entries {
		dir := filepath.Join(r.root, e.Name())
		published, starting := strings.HasPrefix(e.Name(), scratchPrefix), strings.HasPrefix(e.Name(), scratchInit)
		if !e.IsDir() || (!published && !starting) || dir == r.dir {
			continue
		}
		old := false
		if info, err := e.Info(); err == nil {
			old = time.Since(info.ModTime()) > scratchOrphanAge
		}
		if starting && !old {
			continue
		}
		f, err := os.OpenFile(filepath.Join(dir, scratchLock), os.O_RDWR, 0)
		if err != nil {
			if old {
				_ = os.RemoveAll(dir)
			}
			continue
		}
		if unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB) == nil {
			_ = os.RemoveAll(dir)
		}
		_ = f.Close()
	}
}

// job opens the scratch of one job, or refuses when the file system has less free space than the cap of a job.
func (r *scratchRoot) job() (*jobScratch, error) {
	if err := r.open(); err != nil {
		return nil, err
	}
	r.sweep()
	free, err := r.free(r.dir)
	if err != nil {
		return nil, err
	}
	if free < r.bytes {
		return nil, errScratchSpace
	}
	dir, err := os.MkdirTemp(r.dir, "job-")
	if err != nil {
		return nil, err
	}
	return &jobScratch{root: r, dir: dir}, nil
}

func (r *scratchRoot) close() {
	if r.lock != nil {
		_ = os.RemoveAll(r.dir)
		_ = r.lock.Close()
	}
}

// jobScratch keeps two counts: used is the cap ledger, which a write charges before it runs, and onDisk and written
// count only the bytes that writes stored, for the gauge and the job histogram.
type jobScratch struct {
	root    *scratchRoot
	dir     string
	used    atomic.Int64
	onDisk  atomic.Int64
	written atomic.Int64
}

func (j *jobScratch) writer() mtsx.Scratch { return &localScratch{job: j} }

func (j *jobScratch) stored(n int64) {
	j.onDisk.Add(n)
	j.root.live.Add(n)
}

func (j *jobScratch) remove() {
	_ = os.RemoveAll(j.dir)
	j.stored(-j.onDisk.Load())
}

type localScratch struct {
	job  *jobScratch
	once sync.Once
	dir  string
	err  error
}

func (s *localScratch) Create(name string) (mtsx.ScratchFile, error) {
	s.once.Do(func() { s.dir, s.err = os.MkdirTemp(s.job.dir, "w-") })
	if s.err != nil {
		return nil, s.err
	}
	f, err := os.OpenFile(filepath.Join(s.dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	s.job.root.made.Add(1)
	return &localFile{f: f, job: s.job}, nil
}

func (s *localScratch) Open(name string) (io.ReadCloser, error) {
	return os.Open(filepath.Join(s.dir, name))
}

type localFile struct {
	f        *os.File
	job      *jobScratch
	n        int64
	once     sync.Once
	err      error
	canceled sync.Once
}

func (f *localFile) Write(p []byte) (int, error) {
	if f.job.used.Add(int64(len(p))) > f.job.root.bytes {
		return 0, errScratchFull
	}
	n, err := f.f.Write(p)
	f.n += int64(n)
	f.job.written.Add(int64(n))
	f.job.stored(int64(n))
	return n, err
}

func (f *localFile) Close() error {
	f.once.Do(func() { f.err = f.f.Close() })
	return f.err
}

func (f *localFile) Cancel() {
	f.canceled.Do(func() {
		_ = f.Close()
		if os.Remove(f.f.Name()) == nil {
			f.job.stored(-f.n)
		}
	})
}
