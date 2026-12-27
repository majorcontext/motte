package bucket_test

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"go.majorcontext.com/motte/internal/bucket"
)

// heldBucket counts the reads at work and ends them when ctx does.
type heldBucket struct {
	bucket.Store
	now atomic.Int64
}

func (b *heldBucket) Get(ctx context.Context, _ string) ([]byte, error) {
	b.now.Add(1)
	defer b.now.Add(-1)
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestLimitKeepsPermitsFree: without the share one caller takes the permits of the others, and without the bound of the
// reads ahead a read that a caller waits on finds none.
func TestLimitKeepsPermitsFree(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		held := &heldBucket{}
		st := bucket.Limit(held, bucket.NewSlots(8, 2))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		share := bucket.WithShare(ctx, 3)
		for want, ctx := range map[int64]context.Context{3: bucket.WithAhead(share), 6: bucket.WithAhead(ctx), 8: bucket.WithUseOf(share, ctx)} {
			ctx, cancel := context.WithCancel(ctx)
			for range 9 {
				go func() { _, _ = st.Get(ctx, "k") }()
			}
			synctest.Wait()
			if got := held.now.Load(); got != want {
				t.Errorf("%d of 9 reads are at work, want %d", got, want)
			}
			cancel()
			synctest.Wait()
		}
	})
}
