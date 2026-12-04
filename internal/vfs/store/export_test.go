package store

import (
	"os"
	"syscall"

	"github.com/majorcontext/motte/internal/gitpack"
)

func CreateLockedTempForTest(dir string) (*os.File, error) { return createLockedTemp(dir) }

type SegStore = segStore

type SegBlob = segBlob

func OpenSegStore(dir string) (*SegStore, error) { return openSegStore(dir) }

func (s *SegStore) Abandon() {
	s.mu.Lock()
	_ = syscall.Flock(int(s.active.f.Fd()), syscall.LOCK_UN)
	_ = s.active.f.Close()
	s.active = nil
	s.mu.Unlock()
}

func NewSegBlob(data []byte) SegBlob { return segBlob{gitpack.Hash(gitpack.Blob, data), data} }

func (b SegBlob) SHA() gitpack.SHA { return b.sha }

func SealCache(c *Cache) error { return c.segs.Seal() }

func EvictOldestSegment(c *Cache) bool { _, ok := c.segs.evictOldest(); return ok }

func (s *SegStore) EvictOldest() bool { _, ok := s.evictOldest(); return ok }

func (c *TreeCache) Add(t *Tree) { c.put(t) }

func (s *SegStore) OpenFiles() int64 { return s.open.Load() }
