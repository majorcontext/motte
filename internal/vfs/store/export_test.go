package store

import (
	"context"
	"syscall"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerchunk"
)

type SegStore = segStore

type SegBlob = segBlob

func OpenSegStore(dir string) (*SegStore, error) { return openSegStore(dir) }

func (s *SegStore) Put(items []SegBlob) (int64, error) {
	return s.putBlobs(context.Background(), items)
}

func (s *SegStore) Open(sha gitpack.SHA) (SegHandle, bool) {
	return s.openBlob(context.Background(), sha)
}

func (s *SegStore) Has(sha gitpack.SHA) bool { return s.hasBlob(context.Background(), sha) }

func (s *SegStore) Abandon() {
	s.mu.Lock()
	if s.active != nil {
		_ = s.active.f.Close()
	}
	s.active = nil
	_ = syscall.Flock(int(s.lock.Fd()), syscall.LOCK_UN)
	_ = s.lock.Close()
	s.mu.Unlock()
}

func NewSegBlob(data []byte) SegBlob { return segBlob{gitpack.Hash(gitpack.Blob, data), data} }

func (b SegBlob) SHA() gitpack.SHA { return b.sha }

func SealCache(c *Cache) error { return c.segs.Seal() }

func EvictOldestSegment(c *Cache) bool { _, ok := c.segs.evictOldest(); return ok }

func (s *SegStore) EvictOldest() bool { _, ok := s.evictOldest(); return ok }

func (c *TreeCache) Add(t *Tree) { c.put(t) }

func (s *SegStore) OpenFiles() int64 { return s.open.Load() }

func PrefetchWaiting() int64 { return prefetchWaiting.Load() }

var DecodeTree = decodeTree

func ParseLockHolders(table string, major, minor uint32, ino uint64) []int {
	return parseLockHolders(table, lockID{major, minor, ino})
}

func (c *Cache) AfterFetch(f func()) { c.afterFetch = f }

func (c *Cache) BeforeMark(f func()) { c.beforeMark = f }

// ShareNewPrefetchSlots gives the caches slots of their own, because a wait for a slot from outside a synctest bubble stops its clock.
func ShareNewPrefetchSlots(caches ...*Cache) {
	slots := newBlobSlots()
	for _, c := range caches {
		c.blobSlots = slots
	}
}

// OwnQuiet gives the cache mounts and prefetches of its own, and returns what begins one.
func OwnQuiet(c *Cache) func() (done func()) {
	c.quiet = newQuiet()
	return c.quiet.busy
}

// SetBuildFetchMost sets the most bytes that a build of chunks asks the service for.
func SetBuildFetchMost(c *Cache, n int64) { c.buildFetchMost = n }

func (c *Cache) FetchMissing(ctx context.Context, blobs []layerchunk.Blob, turn func() error) error {
	return c.fetchMissing(ctx, blobs, turn, &ChunkBuild{})
}
