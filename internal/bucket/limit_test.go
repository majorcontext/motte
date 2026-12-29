package bucket_test

import (
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/bucket/mem"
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

// TestLimitKeepsPermitsFree: without the bound of the reads ahead, a read that a caller waits on finds no permit.
func TestLimitKeepsPermitsFree(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		held := &heldBucket{}
		st := bucket.Limit(held, bucket.NewSlots(8, 2))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		for want, ctx := range map[int64]context.Context{6: bucket.WithAhead(ctx, true), 7: bucket.WithBulk(ctx, true), 8: ctx} {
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

// TestLimitRefusesACancelledRead: a store can ignore the context, so a read of a request that is gone must not reach it
// when permits are free.
func TestLimitRefusesACancelledRead(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	st := mem.New()
	if _, err := st.Create(t.Context(), "k", []byte("d")); err != nil {
		t.Fatal(err)
	}
	for _, ahead := range []bool{false, true} {
		if d, err := bucket.Limit(st, bucket.NewSlots(8, 2)).Get(bucket.WithAhead(ctx, ahead), "k"); err == nil {
			t.Errorf("ahead %v: a cancelled read returned %q", ahead, d)
		}
	}
}
