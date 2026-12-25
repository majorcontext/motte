package store

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"go.majorcontext.com/motte/internal/bucket"
)

// heldBucket keeps each read of a range until open closes.
type heldBucket struct {
	bucket.Store
	open  chan struct{}
	reads atomic.Int64
}

func (h *heldBucket) GetRange(ctx context.Context, _ string, _, n int64) ([]byte, error) {
	h.reads.Add(1)
	select {
	case <-h.open:
		return bytes.Repeat([]byte{1}, int(n)), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// TestRequestsThatMissTheSameBlocksReadThemOnce covers a walk and its read ahead that miss one span of a layer at the
// same time, and a request that waits for a read whose own request goes away.
func TestRequestsThatMissTheSameBlocksReadThemOnce(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		leave bool
		reads int64
	}{{"both stay", false, 1}, {"the reader leaves", true, 2}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				st := &heldBucket{open: make(chan struct{})}
				s := New(st, nil)
				read := func(ctx context.Context) <-chan error {
					done := make(chan error, 1)
					go func() {
						done <- s.readRuns(ctx, "k", "k", []int{0, 1, 2, 3}, func(i int) (int64, int64) { return int64(i) * 8, 8 }, func(_ int, b []byte) ([]byte, error) { return b, nil })
					}()
					synctest.Wait()
					return done
				}
				ctx, leave := context.WithCancel(t.Context())
				defer leave()
				first, second := read(ctx), read(t.Context())
				if tc.leave {
					leave()
					if err := <-first; err == nil {
						t.Error("the request that left got its blocks")
					}
					synctest.Wait()
				}
				close(st.open)
				if err := <-second; err != nil {
					t.Fatal(err)
				}
				if !tc.leave {
					if err := <-first; err != nil {
						t.Error(err)
					}
				}
				for i := range 4 {
					if _, held := s.cachedBlock(blockKey{"k", i}); !held {
						t.Errorf("block %d is not in the cache", i)
					}
				}
				if st.reads.Load() != tc.reads {
					t.Errorf("%d reads of the bucket, want %d", st.reads.Load(), tc.reads)
				}
			})
		})
	}
}
