package store_test

import (
	"context"
	"path"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

type heldLayerLoads struct {
	bucket.Store
	open    chan struct{}
	waiting atomic.Int64
}

func (b *heldLayerLoads) hold(key string) {
	if path.Ext(key) == ".midx" || path.Ext(key) == ".idx" {
		b.waiting.Add(1)
		<-b.open
	}
}

func (b *heldLayerLoads) Get(ctx context.Context, key string) ([]byte, error) {
	b.hold(key)
	return b.Store.Get(ctx, key)
}

func (b *heldLayerLoads) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	b.hold(key)
	return b.Store.GetRange(ctx, key, off, n)
}

func TestALookupOnAColdServiceLoadsItsLayersTogether(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	w.svc.StopKept()
	flatChain(t, w, func(i int) [][]byte { return distinct(i, 1, 64) }, 4)
	oldest := gitpack.Hash(gitpack.Blob, distinct(0, 1, 64)[0])
	synctest.Test(t, func(t *testing.T) {
		held := &heldLayerLoads{Store: w.mem, open: make(chan struct{})}
		svc := store.New(held, w.meta)
		done := make(chan error, 1)
		go func() { _, _, err := svc.Get(t.Context(), repo, oldest); done <- err }()
		synctest.Wait()
		if n := held.waiting.Load(); n < 2 {
			t.Errorf("%d layer load ran at once", n)
		}
		close(held.open)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
