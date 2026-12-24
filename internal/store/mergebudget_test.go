package store_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/store"
)

type lateLayers struct {
	bucket.Store
	wait time.Duration
	// stuck names the files whose first records never arrive. The directory at the end of a file does arrive: its load
	// is shared and has a time limit of its own, which would race with the budget of a later step.
	stuck atomic.Pointer[string]
	reads atomic.Int64
}

func (b *lateLayers) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	b.reads.Add(1)
	if s := b.stuck.Load(); s != nil && off == 0 && strings.Contains(key, *s) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	time.Sleep(b.wait) //lint:allow wallclock every caller runs inside synctest.Test
	return b.Store.GetRange(ctx, key, off, n)
}

func (w *world) addBlobLayers(name string, layers, records int) {
	w.t.Helper()
	row, err := w.meta.Manifest(w.t.Context(), repo.String())
	var m midx.Manifest
	if err == nil {
		if m, err = midx.DecodeManifest(row.Body); err != nil {
			w.t.Fatal(err)
		}
	}
	for range layers {
		w.n++
		pack := midx.Pack{ID: fmt.Sprintf("%064x", w.n), Bytes: 40 << 20}.Keyed()
		b := midx.NewBuilder([]midx.Pack{pack}, records)
		for i := range records {
			r := midx.Record{Off: uint32(12 + i)}
			binary.BigEndian.PutUint32(r.SHA[:], uint32(i))
			binary.BigEndian.PutUint32(r.SHA[4:], uint32(w.n))
			if err := b.Add(r); err != nil {
				w.t.Fatal(err)
			}
		}
		l, err := b.Finish()
		if err != nil {
			w.t.Fatal(err)
		}
		key := fmt.Sprintf("midx/%s-%d.midx", name, w.n)
		if _, err := w.mem.Create(w.t.Context(), "repos/native/"+b64("repo_x")+"/"+key, l.Data); err != nil {
			w.t.Fatal(err)
		}
		m.Layers = append(m.Layers, midx.Entry{Key: key, Objects: records, Bytes: pack.Bytes, NPacks: 1, Packs: []midx.Pack{pack}, Size: int64(len(l.Data)), Dir: l.Dir, Class: midx.ClassBlob})
	}
	body, err := m.Encode()
	if err != nil {
		w.t.Fatal(err)
	}
	if _, err := w.meta.SwapManifest(w.t.Context(), repo.String(), row.Generation, body); err != nil {
		w.t.Fatal(err)
	}
}

func TestAMergeOfLargeLayersOnASlowBucketEndsInItsTimeBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		w.addBlobLayers("large", 2, 140_000)
		slow := &lateLayers{Store: w.mem, wait: 36 * time.Millisecond}
		svc := store.New(slow, w.meta)
		b := store.DefaultBudgets()
		b.Merge.Time /= 5
		start := time.Now()
		if _, err := svc.MaintainWithin(t.Context(), repo, b); err != nil {
			t.Fatal(err)
		}
		if st := svc.MaintStats(); st.MergeRuns != 1 || w.layers() != 1 {
			t.Fatalf("%d merges, %d layers after %d reads in %v: a fifth of a merge of 1.4 million records must end in a fifth of the time budget", st.MergeRuns, w.layers(), slow.reads.Load(), time.Since(start))
		}
	})
}

func TestAMergeThatWasCutKeepsItsBackoffWhileSmallerMergesSucceed(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		w := newWorld(t)
		w.addBlobLayers("large", 2, 9000)
		slow, large := &lateLayers{Store: w.mem}, "large"
		slow.stuck.Store(&large)
		svc := store.New(slow, w.meta)
		b := store.DefaultBudgets()
		b.Merge.Objects = 30_000
		pass := func() {
			if _, err := svc.MaintainWithin(t.Context(), repo, b); err != nil {
				t.Fatal(err)
			}
		}
		for range 60 {
			w.addBlobLayers("small", 2, 4)
			pass()
			time.Sleep(10 * time.Second)
		}
		if st := svc.MaintStats(); st.MergeRuns < 60 || st.YieldTime > 5 {
			t.Fatalf("%d small merges ended and the large one was cut %d times in 10 minutes, want at most 5 tries, each after twice the wait of the one before", st.MergeRuns, st.YieldTime)
		}
		slow.stuck.Store(nil)
		before := svc.MaintStats().MergeObjects
		time.Sleep(time.Hour)
		pass()
		pass()
		if n := svc.MaintStats().MergeObjects - before; n != 18_000 {
			t.Fatalf("merges of %d records after the bucket recovered and the wait ended, want the large run of 18000", n)
		}
	})
}
