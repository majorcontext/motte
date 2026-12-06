package store

import (
	"context"
	"time"

	"github.com/majorcontext/motte/internal/gitpack"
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

// WalkBytes is the encoded walk of tip: derived from the kept walk of its parent, or computed in full.
func WalkBytes(s *Service, repo Repo, tip gitpack.SHA, limit int, maxBytes int64, derive bool) ([]byte, bool, error) {
	var a walkAnswer
	ok := true
	var err error
	if derive {
		a, ok, err = s.deriveWalk(context.Background(), 0, walkJob{repo: repo, tip: tip}, limit, maxBytes, nil)
	} else {
		a, ok, err = s.walkCommits(context.Background(), repo, tip, limit, maxBytes, nil)
	}
	return encodeWalk(a, time.Time{}), ok, err
}

const WalkRetention = walkMemoMax + walkPruneEvery

// PendingTip is the tip of the queued job of the ref, and whether there is one.
func PendingTip(s *Service, repo Repo, ref string) (gitpack.SHA, bool) {
	s.preMu.Lock()
	defer s.preMu.Unlock()
	j, ok := s.prePending[repo.String()+"\x00"+ref]
	return j.tip, ok
}
