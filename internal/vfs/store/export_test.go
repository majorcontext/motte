package store

import (
	"io"
	"os"
	"syscall"

	"github.com/majorcontext/motte/internal/gitpack"
)

func CreateLockedTempForTest(dir string) (*os.File, error) { return createLockedTemp(dir) }

func Publish(c *Cache, s gitpack.SHA, size int64, fill func(io.Writer) error) error {
	return c.publish(s, size, fill)
}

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

func EvictFilesWhile(dir string, over func() bool) { evictFilesWhile(dir, over) }

func SealCache(c *Cache) error { return c.segs.Seal() }

func EvictOldestSegment(c *Cache) bool { return c.segs.evictOldest() }

func (s *SegStore) EvictOldest() bool { return s.evictOldest() }

func (c *TreeCache) Add(t *Tree) { c.put(t) }
