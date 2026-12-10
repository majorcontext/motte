package store_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
)

func TestAPrefetchTakesASlotForEachRangeAndReleasesIt(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	rng := rand.New(rand.NewPCG(5, 6))
	var shas []gitpack.SHA
	for range 12 {
		data := make([]byte, 300<<10)
		fillRandom(rng, data)
		if _, err := w.svc.PutObjects(t.Context(), repo, []gitpack.Object{{Type: gitpack.Blob, Data: data}}); err != nil {
			t.Fatal(err)
		}
		shas = append(shas, gitpack.Hash(gitpack.Blob, data))
	}
	var cur, peak, taken atomic.Int64
	slot := func(context.Context) (func(), error) {
		taken.Add(1)
		n := cur.Add(1)
		for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
		}
		return func() { cur.Add(-1) }, nil
	}
	rd, err := w.cold().Reader(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	rd.WithRangeSlots(2, slot).Prefetch(t.Context(), shas)
	if taken.Load() == 0 || cur.Load() != 0 || peak.Load() > 2 {
		t.Errorf("slots taken %d, held at the end %d, peak %d: want some taken, none held, at most 2 at once", taken.Load(), cur.Load(), peak.Load())
	}
	refuse := func(context.Context) (func(), error) { return nil, errors.New("no slot") }
	rd, err = w.cold().Reader(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	rd.WithRangeSlots(2, refuse).Prefetch(t.Context(), shas)
	for _, sha := range shas {
		if _, _, err := rd.Get(t.Context(), sha); err != nil {
			t.Fatalf("a prefetch without slots must leave the read to Get: %v", err)
		}
	}
}

func TestAPrefetchSlotLastsAsLongAsTheRangeReadAfterTheRequestLeaves(t *testing.T) {
	t.Parallel()
	g, rd, _, shas := warmWorld(t)
	g.only = ".pack"
	sem := make(chan struct{}, 1)
	attempts := make(chan struct{}, 64)
	slot := func(ctx context.Context) (func(), error) {
		attempts <- struct{}{}
		select {
		case sem <- struct{}{}:
			return func() { <-sem }, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	rd = rd.WithRangeSlots(4, slot)
	for i := range 3 {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { rd.Prefetch(ctx, shas[i:i+1]); close(done) }()
		<-attempts
		if i == 0 {
			<-g.started
		}
		cancel()
		<-done
	}
	if n := g.cur.Load(); n != 1 {
		t.Errorf("%d pack reads ran with one slot after three requests left, want 1", n)
	}
	close(g.release)
}
