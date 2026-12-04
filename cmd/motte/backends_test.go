package main

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/majorcontext/motte/internal/bucket"
)

type counted struct {
	bucket.Store
	delay, stop    time.Duration
	inFlight, peak *atomic.Int64
}

func (c counted) GetRange(ctx context.Context, _ string, _, _ int64) ([]byte, error) {
	now := c.inFlight.Add(1)
	for p := c.peak.Load(); now > p && !c.peak.CompareAndSwap(p, now); p = c.peak.Load() {
	}
	defer c.inFlight.Add(-1)
	select {
	case <-time.After(c.delay): //lint:allow wallclock the test runs this in a synctest bubble
		return []byte("x"), nil
	case <-ctx.Done():
		time.Sleep(c.stop) //lint:allow wallclock the test runs this in a synctest bubble
		return nil, ctx.Err()
	}
}

// TestOpenBucketBoundsThePhysicalReadsBelowTheHedge: a hedged read starts two reads of the object store, and a cancelled
// loser runs on until the store stops it, so the limit of the service must hold for each physical read.
func TestOpenBucketBoundsThePhysicalReadsBelowTheHedge(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var inFlight, peak atomic.Int64
		primary := counted{delay: 5 * time.Second, stop: 300 * time.Millisecond, inFlight: &inFlight, peak: &peak}
		alt := counted{delay: time.Millisecond, inFlight: &inFlight, peak: &peak}
		b := bucketBackend{kind: "test", open: func(context.Context, config) (bucket.Store, bucket.Store, error) { return primary, alt, nil }}
		h, err := openBucketOf(t.Context(), b, config{})
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for range 3 * bucket.DefaultReads {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = h.GetRange(context.Background(), "k", 0, 4096)
			}()
		}
		wg.Wait()
		time.Sleep(time.Second) //lint:allow wallclock synctest bubble
		if got := peak.Load(); got > bucket.DefaultReads || got == 0 {
			t.Errorf("%d physical reads at once, want some and at most %d", got, bucket.DefaultReads)
		}
	})
}
