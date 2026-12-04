package store

import (
	"context"

	"golang.org/x/sync/semaphore"

	"github.com/majorcontext/motte/internal/bucket"
)

// DefaultBucketReads is the most reads of the bucket that a service has at work at the same time. Object stores
// throttle a high fan-out of reads on one prefix, and a mount of many workspaces at once, with the reads of each, would
// pass it.
const DefaultBucketReads = 256

type gatedBucket struct {
	bucket.Store
	slots *semaphore.Weighted
}

func (g gatedBucket) Unwrap() bucket.Store { return g.Store }

func (g gatedBucket) Get(ctx context.Context, key string) ([]byte, error) {
	if err := g.slots.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer g.slots.Release(1)
	return g.Store.Get(ctx, key)
}

func (g gatedBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if err := g.slots.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer g.slots.Release(1)
	return g.Store.GetRange(ctx, key, off, n)
}
