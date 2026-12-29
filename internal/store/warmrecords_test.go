package store_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/internal/store"
)

const small, big = 900 * 28, 2400 * 28

type midFail struct {
	*spy
	fail atomic.Bool
}

func (b *midFail) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if b.fail.Load() && strings.HasSuffix(key, ".midx") && off == 2*2*7168 {
		return nil, errors.New("range lost")
	}
	return b.spy.GetRange(ctx, key, off, n)
}

func warmRecordsWorld(t *testing.T, w *world, opts ...store.Option) (*world, *midFail, *store.Service) {
	t.Helper()
	if w == nil {
		w = newWorld(t)
		for range 12 {
			w.push(300)
		}
		for range 6 {
			if err := w.svc.Maintain(t.Context(), repo); err != nil {
				t.Fatal(err)
			}
		}
	}
	b := &midFail{spy: w.spy}
	svc := store.New(b, w.meta, append(opts, store.WithClock(w.clock), store.WithGrace(grace))...)
	if err := svc.Warm(t.Context(), []store.Repo{repo}, 4); err != nil {
		t.Fatal(err)
	}
	return w, b, svc
}

func warmRecords(t *testing.T, svc *store.Service, layer, total int64) (store.WarmedRecords, error) {
	return svc.WarmRecords(t.Context(), []store.Repo{repo}, layer, total)
}

func lookupReads(t *testing.T, w *world, svc *store.Service) int64 {
	t.Helper()
	before := w.spy.reads.Load()
	if _, err := svc.Has(t.Context(), repo, w.have); err != nil {
		t.Fatal(err)
	}
	return w.spy.reads.Load() - before
}

func TestWarmRecords(t *testing.T) {
	t.Parallel()
	w, _, _ := warmRecordsWorld(t, nil)
	t.Run("the layers within the caps, smallest first", func(t *testing.T) {
		for _, c := range []struct{ layer, total, bytes int64 }{{1, store.WarmRecordTotalBytes, 0}, {store.WarmRecordLayerBytes, store.WarmRecordTotalBytes, small + big}, {big, small, small}, {store.WarmRecordLayerBytes, big - 1, small}} {
			_, _, svc := warmRecordsWorld(t, w)
			if got, err := warmRecords(t, svc, c.layer, c.total); err != nil || got.Bytes != c.bytes {
				t.Fatalf("WarmRecords(%d, %d) = %+v, %v, want %d bytes", c.layer, c.total, got, err, c.bytes)
			}
		}
	})
	t.Run("a chunk that failed between cached ends is read again", func(t *testing.T) {
		_, b, svc := warmRecordsWorld(t, w, store.WithWarmChunkBlocks(2))
		b.fail.Store(true)
		if _, err := warmRecords(t, svc, store.WarmRecordLayerBytes, store.WarmRecordTotalBytes); err == nil {
			t.Fatal("WarmRecords succeeded with a lost chunk")
		}
		b.fail.Store(false)
		if _, err := warmRecords(t, svc, store.WarmRecordLayerBytes, store.WarmRecordTotalBytes); err != nil {
			t.Fatal(err)
		}
		if n := lookupReads(t, w, svc); n != 0 {
			t.Fatalf("lookups after the repaired warm made %d bucket reads, want 0", n)
		}
	})
	t.Run("a layer that evicts does not count", func(t *testing.T) {
		_, _, svc := warmRecordsWorld(t, w, store.WithIndexCacheBytesForTest(small+2048))
		if got, err := warmRecords(t, svc, store.WarmRecordLayerBytes, store.WarmRecordTotalBytes); err != nil || got.Layers != 1 || got.Bytes != small {
			t.Fatalf("WarmRecords = %+v, %v, want only the small layer", got, err)
		}
	})
}
