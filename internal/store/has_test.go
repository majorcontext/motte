package store_test

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/store"
)

type heldBlocks struct {
	bucket.Store
	mu      sync.Mutex
	armed   bool
	waiting []chan struct{}
}

func (h *heldBlocks) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	h.mu.Lock()
	if h.armed && !strings.HasSuffix(key, ".pack") {
		c := make(chan struct{})
		h.waiting = append(h.waiting, c)
		h.mu.Unlock()
		<-c
	} else {
		h.mu.Unlock()
	}
	return h.Store.GetRange(ctx, key, off, n)
}

func (h *heldBlocks) releaseAll() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, c := range h.waiting {
		close(c)
	}
	n := len(h.waiting)
	h.waiting = nil
	return n
}

// A has of many names over a layer whose blocks miss the cache waits one bucket round trip per block when it reads them
// one after another.
func TestHasReadsTheBlocksOfALayerTogether(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for range 24 {
		w.push(64)
	}
	synctest.Test(t, func(t *testing.T) {
		h := &heldBlocks{Store: w.mem}
		svc := store.New(h, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
		if _, err := svc.Has(t.Context(), repo, w.have[:1]); err != nil {
			t.Fatal(err)
		}
		h.armed = true
		done := make(chan []bool, 1)
		go func() {
			got, err := svc.Has(t.Context(), repo, w.have)
			if err != nil {
				t.Error(err)
			}
			done <- got
		}()
		rounds, widest := 0, 0
		for {
			synctest.Wait()
			if n := h.releaseAll(); n > 0 {
				rounds, widest = rounds+1, max(widest, n)
				continue
			}
			got := <-done
			for i, ok := range got {
				if !ok {
					t.Fatalf("name %d of %d is absent", i, len(got))
				}
			}
			break
		}
		if widest < 4 {
			t.Errorf("%d rounds of block reads, at most %d at once, want the 5 missing blocks of the large layer in one round", rounds, widest)
		}
	})
}

func TestHasAnswersAbsentWhenALayerFileIsGone(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.push(2)
	for _, k := range w.mem.keys() {
		if !strings.HasSuffix(k, ".pack") {
			w.mem.mu.Lock()
			delete(w.mem.m, k)
			w.mem.mu.Unlock()
		}
	}
	got, err := w.cold().Has(t.Context(), repo, w.have)
	if err != nil || len(got) != 2 || got[0] || got[1] {
		t.Errorf("%v, %v, want two absent names and no error", got, err)
	}
}

func TestHasAnswersAbsentWhenABlockIsGoneAfterItsLayerLoaded(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	for range 24 {
		w.push(64)
	}
	svc := w.cold()
	if _, err := svc.Has(t.Context(), repo, w.have[:1]); err != nil {
		t.Fatal(err)
	}
	for _, k := range w.mem.keys() {
		if !strings.HasSuffix(k, ".pack") {
			w.mem.mu.Lock()
			delete(w.mem.m, k)
			w.mem.mu.Unlock()
		}
	}
	got, err := svc.Has(t.Context(), repo, w.have)
	if err != nil || !got[0] || !slices.Contains(got, false) {
		t.Errorf("%v, first name present: %v, every name present: %v, want the name of the cached block present and the names of the gone blocks absent", err, got[0], !slices.Contains(got, false))
	}
}
