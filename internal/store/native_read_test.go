package store_test

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/majorcontext/motte/internal/bucket"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/store"
)

type recordReads struct {
	bucket.Store
	mu   sync.Mutex
	offs []int64
}

func (b *recordReads) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.HasSuffix(key, ".npack") {
		b.mu.Lock()
		b.offs = append(b.offs, off)
		b.mu.Unlock()
	}
	return b.Store.GetRange(ctx, key, off, n)
}

func nativeBlobs(t *testing.T, w *world, n int) ([]gitpack.SHA, map[gitpack.SHA][]byte) {
	t.Helper()
	data := map[gitpack.SHA][]byte{}
	var objs []gitpack.Object
	for i := range n {
		objs = append(objs, blob(noise(uint64(100+i), 2500)))
	}
	names, err := w.svc.PutObjects(t.Context(), repo, append(objs, blob([]byte{})))
	if err != nil {
		t.Fatal(err)
	}
	for i, sha := range names {
		data[sha] = append(objs, blob([]byte{}))[i].Data
	}
	return names, data
}

func TestARecordReadAheadSurvivesAReloadOfItsLayer(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.svc = store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	names, data := nativeBlobs(t, w, 100)
	reads := &recordReads{Store: w.mem}
	svc := store.New(reads, w.meta, store.WithRangeCache(0))
	rd, err := svc.Reader(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	rd.Prefetch(t.Context(), names)
	store.DropLayers(svc)
	runtime.GC()
	reads.offs = nil
	for _, sha := range names {
		if _, got, err := rd.Get(t.Context(), sha); err != nil || string(got) != string(data[sha]) {
			t.Fatalf("read of %s after the reload: %d bytes, %v", sha, len(got), err)
		}
	}
	var record int
	for _, off := range reads.offs {
		if off < 100*2500-32<<10 {
			record++
		}
	}
	if record == len(reads.offs) {
		t.Fatalf("the reads after the drop read no tail: the layer did not reload")
	}
	if record > 0 {
		t.Errorf("the reads after the reload made %d record reads of %d reads: the read ahead must answer them", record, len(reads.offs))
	}
}

func TestACopyOfNativeRecordsStopsOnItsReservationAndOnDamage(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.svc = store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	names, _ := nativeBlobs(t, w, 20)
	stop := errors.New("stop")
	rd, err := w.cold().Reader(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	err = rd.Copy(t.Context(), names, 0, func(int64) error { return stop }, func(gitpack.SHA, *gitpack.Raw) error { calls++; return nil })
	if !errors.Is(err, stop) || calls != 0 {
		t.Errorf("a copy whose reservation fails: %v after %d objects, want the error before any object", err, calls)
	}
	sizes := []int{1000, 900 << 10, 1000, 900 << 10, 1000}
	var objs []gitpack.Object
	for i, n := range sizes {
		objs = append(objs, blob(noise(uint64(200+i), n)))
	}
	big, err := w.svc.PutObjects(t.Context(), repo, objs)
	if err != nil {
		t.Fatal(err)
	}
	if rd, err = w.cold().Reader(t.Context(), repo); err != nil {
		t.Fatal(err)
	}
	var largest int64
	wholes := 0
	err = rd.Copy(t.Context(), big, 0, func(n int64) error { largest = max(largest, n); return nil }, func(sha gitpack.SHA, raw *gitpack.Raw) error {
		if raw != nil && raw.Whole != nil && gitpack.Hash(raw.Type, raw.Whole) == sha {
			wholes++
		}
		return nil
	})
	if err != nil || wholes != len(sizes) || largest != 900<<10 {
		t.Errorf("a copy of records near the run bound: %d of %d whole, largest %d, %v", wholes, len(sizes), largest, err)
	}
	for k, b := range w.mem.m {
		if strings.HasSuffix(k, ".npack") {
			b[16+100] ^= 1
		}
	}
	rd, err = w.cold().Reader(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	err = rd.Copy(t.Context(), names, 0, nil, func(sha gitpack.SHA, raw *gitpack.Raw) error {
		if raw == nil {
			_, _, err := rd.Get(t.Context(), sha)
			return err
		}
		if gitpack.Hash(raw.Type, raw.Whole) != sha {
			t.Errorf("the copy gave the wrong bytes for %s", sha)
		}
		return nil
	})
	if !errors.Is(err, store.ErrInvalid) {
		t.Errorf("a copy of a damaged record: %v, want ErrInvalid", err)
	}
}
