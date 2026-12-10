package store_test

import (
	"context"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

type gatedBucket struct {
	bucket.Store
	cur, peak, reads atomic.Int64
	started          chan struct{}
	release          chan struct{}
	only             string
}

func (b *gatedBucket) enter(key string) func() {
	if b.only != "" && !strings.Contains(key, b.only) {
		return func() {}
	}
	b.reads.Add(1)
	n := b.cur.Add(1)
	for p := b.peak.Load(); n > p && !b.peak.CompareAndSwap(p, n); p = b.peak.Load() {
	}
	select {
	case b.started <- struct{}{}:
	default:
	}
	<-b.release
	return func() { b.cur.Add(-1) }
}

func (b *gatedBucket) Get(ctx context.Context, key string) ([]byte, error) {
	defer b.enter(key)()
	return b.Store.Get(ctx, key)
}

func (b *gatedBucket) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	defer b.enter(key)()
	return b.Store.GetRange(ctx, key, off, n)
}

func warmWorld(t *testing.T) (*gatedBucket, *store.Reader, *store.Reader, []gitpack.SHA) {
	t.Helper()
	w := newWorld(t)
	rng := rand.New(rand.NewPCG(7, 8))
	var shas []gitpack.SHA
	for range 5 {
		data := make([]byte, 64<<10)
		fillRandom(rng, data)
		for _, r := range []store.Repo{repo, otherRepo} {
			if _, err := w.svc.PutObjects(t.Context(), r, []gitpack.Object{{Type: gitpack.Blob, Data: data}}); err != nil {
				t.Fatal(err)
			}
		}
		shas = append(shas, gitpack.Hash(gitpack.Blob, data))
	}
	g := &gatedBucket{Store: w.mem, started: make(chan struct{}, 64), release: make(chan struct{})}
	svc := store.New(g, w.meta, store.WithClock(w.clock), store.WithGrace(grace))
	rd, err := svc.Reader(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	rd2, err := svc.Reader(t.Context(), otherRepo)
	if err != nil {
		t.Fatal(err)
	}
	return g, rd, rd2, shas
}

func TestAWarmThatIsCanceledStartsNoRead(t *testing.T) {
	t.Parallel()
	g, rd, _, _ := warmWorld(t)
	close(g.release)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	rd.Warm(ctx, 4, func(context.Context) (func(), error) { return func() {}, nil })
	if n := g.reads.Load(); n != 0 {
		t.Errorf("a warm of a canceled request started %d bucket reads", n)
	}
}

func TestAWarmSlotLastsAsLongAsTheSharedLoadAfterTheRequestLeaves(t *testing.T) {
	t.Parallel()
	g, rd, rd2, _ := warmWorld(t)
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
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { rd.Warm(ctx, 4, slot); close(done) }()
	<-g.started
	cancel()
	<-done
	second := make(chan struct{})
	go func() { rd2.Warm(t.Context(), 4, slot); close(second) }()
	<-attempts
	<-attempts
	if n := g.cur.Load(); n != 1 {
		t.Errorf("%d bucket reads ran with one slot after the first request left, want the one that holds the slot", n)
	}
	close(g.release)
	<-second
	if p := g.peak.Load(); p != 1 {
		t.Errorf("peak of %d bucket reads at once, want 1", p)
	}
}

var otherRepo = store.Repo{Prefix: "native", Path: "repo_y"}
