package store

import (
	"golang.org/x/sync/semaphore"

	"github.com/majorcontext/motte/internal/midx"
)

var MergeNeed = mergeNeed

func SizedLayer(objects int) midx.Entry { return midx.Entry{Objects: objects, Sizes: "midx/x.sz"} }

// OpCacheUsed is the charge that the op log cache holds.
func (s *Service) OpCacheUsed() int64 { return s.opcache.used.Load() }

// WriteEveryPut makes every put of s write its pack, held objects too.
func WriteEveryPut(s *Service) { s.heldCheck = 0 }

// SetFillBlobs sets the blobs that a bulk tree read gathers before a fill.
func SetFillBlobs(s *Service, n int) { s.fillBlobs = n }

// WithWarmChunkBlocks sets the blocks of one read of a warm layer, and WithRawReadBudget the read budget with no lower
// bound, so a test can make a layer need several reads that the budget admits one at a time.
func WithWarmChunkBlocks(n int) Option { return func(s *Service) { s.warmChunk = n } }

func WithRawReadBudget(n int64) Option {
	return func(s *Service) { s.readBudget, s.rflight = n, semaphore.NewWeighted(n) }
}

// WaitForKeptWalks waits until the walks that the service keeps in the background are stored.
func WaitForKeptWalks(s *Service) { s.keepers.Wait() }
