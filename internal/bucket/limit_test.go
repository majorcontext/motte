package bucket_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sync/semaphore"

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

// TestALimitBelowTheHedgeBoundsThePhysicalReads: a hedged read starts two reads of the object store, and a cancelled
// loser runs on until the store stops it, so the limit must hold for each physical read and not for each call.
func TestALimitBelowTheHedgeBoundsThePhysicalReads(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var inFlight, peak atomic.Int64
		slots := semaphore.NewWeighted(2)
		primary := bucket.Limit(counted{delay: 200 * time.Millisecond, stop: 300 * time.Millisecond, inFlight: &inFlight, peak: &peak}, slots)
		alt := bucket.Limit(counted{delay: time.Millisecond, inFlight: &inFlight, peak: &peak}, slots)
		h := bucket.Hedge(primary, alt, bucket.HedgeConfig{Ratio: 1, Min: time.Millisecond, Max: 5 * time.Millisecond})
		var wg sync.WaitGroup
		for range 6 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = h.GetRange(context.Background(), "k", 0, 4096)
			}()
			time.Sleep(10 * time.Millisecond)
		}
		wg.Wait()
		time.Sleep(time.Second)
		if got := peak.Load(); got > 2 || got == 0 || h.HedgeStats().Wins == 0 {
			t.Errorf("%d physical reads at once with %d hedge wins, want at most 2 and some wins", got, h.HedgeStats().Wins)
		}
	})
}
