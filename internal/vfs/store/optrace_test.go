package store

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/trace"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/tel"
)

// batchTime calls wait with the number of blobs before it answers a batch, and reports the call as HTTPStore does.
type batchTime struct {
	Store
	blobs map[gitpack.SHA][]byte
	wait  func(blobs int)
}

func (s batchTime) Blobs(ctx context.Context, shas []gitpack.SHA) ([][]byte, error) {
	defer tel.OpTraceFrom(ctx).StartStore(trace.SpanContext{})()
	s.wait(len(shas))
	out := make([][]byte, len(shas))
	for i, h := range shas {
		out[i] = s.blobs[h]
	}
	return out, nil
}

func opTraceCache(t *testing.T, n int, wait func(int)) (*Cache, []Entry) {
	st := batchTime{blobs: map[gitpack.SHA][]byte{}, wait: wait}
	var es []Entry
	for i := range n {
		b := []byte(fmt.Sprintf("blob %d", i))
		h := gitpack.Hash(gitpack.Blob, b)
		st.blobs[h] = b
		es = append(es, Entry{Name: string(b), Mode: 0o100644, SHA: h, Size: int64(len(b))})
	}
	c := NewCache(st, t.TempDir())
	t.Cleanup(func() { _ = c.Close() })
	return c, es
}

func openTraced(t *testing.T, ctx context.Context, c *Cache, e Entry, rest []Entry) tel.OpTimes {
	ctx, ot := tel.NewOpTrace(ctx)
	f, err := c.Open(ctx, e, func(yield func(Entry) bool) {
		for _, r := range rest {
			if !yield(r) {
				return
			}
		}
	})
	if err != nil {
		t.Error(err)
		return tel.OpTimes{}
	}
	f.Close()
	return ot.Times()
}

// TestAnOpenTellsWhatItWaitedOn: an open that waits for the batch of another reader makes no store call, or only a
// short one, so without its own time the wait has no cause in the trace.
func TestAnOpenTellsWhatItWaitedOn(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, es := opTraceCache(t, 8, func(blobs int) { time.Sleep(time.Duration(blobs) * time.Second) })
		c.PrefetchN = 5
		first := make(chan tel.OpTimes)
		go func() { first <- openTraced(t, t.Context(), c, es[0], es[1:]) }()
		synctest.Wait()

		alone := openTraced(t, t.Context(), c, es[1], nil)
		if alone.Waits[tel.WaitFetch] != time.Second || alone.Waits[tel.WaitSlot] != 0 || alone.Store != time.Second {
			t.Errorf("an open that read its blob alone beside the batch reports %+v, want 1s of fetch wait and of store", alone)
		}
		c.singles.Add(maxSingles)
		full := openTraced(t, t.Context(), c, es[2], nil)
		c.singles.Add(-maxSingles)
		if full.Waits[tel.WaitSlot] != 4*time.Second || full.Waits[tel.WaitFetch] != 0 || full.Store != 0 {
			t.Errorf("an open without a free single read reports %+v, want 4s of slot wait only", full)
		}
		if got := <-first; got.Store != 5*time.Second || got.Running != 0 {
			t.Errorf("the open that fetched reports %+v, want the 5s of its own batch and not the 3s of the batch behind it", got)
		}
	})
}

// freesLock is a context that frees the lock mu when the code under test, which found it taken, asks for a value.
type freesLock struct {
	context.Context
	once *sync.Once
	mu   sync.Locker
}

func (f freesLock) Value(k any) any {
	f.once.Do(f.mu.Unlock)
	return f.Context.Value(k)
}

func TestAnOpenTellsItsLockWaitAndItsLocalWrite(t *testing.T) {
	t.Parallel()
	c, es := opTraceCache(t, 2, func(int) {})
	if err := c.UseSegments(); err != nil {
		t.Fatal(err)
	}
	if got := openTraced(t, t.Context(), c, es[0], nil); got.Waits[tel.LocalWrite] <= 0 || got.Waits[tel.WaitLock] != 0 {
		t.Errorf("an open that stored its blob reports %+v, want a local write and no lock wait", got)
	}
	if err := c.segs.Seal(); err != nil {
		t.Fatal(err)
	}
	c.Trees.claim(t.Context(), gitpack.SHA{1})
	flying := map[gitpack.SHA]chan struct{}{es[0].SHA: make(chan struct{})}
	openSegment := func(ctx context.Context) {
		if h, ok := c.segs.openBlob(ctx, es[0].SHA); ok {
			h.Close()
		}
	}
	openTraced(t, t.Context(), c, es[1], nil)
	idle := &segment{owner: c.segs}
	c.segs.sealed = append(c.segs.sealed, idle)
	for name, step := range map[string]struct {
		mu  sync.Locker
		run func(context.Context)
	}{
		"segment open": {&c.segs.mu, openSegment},
		"segment file": {&c.segs.sealed[0].fmu, openSegment},
		"idle segment": {&idle.fmu, func(ctx context.Context) {
			c.segs.open.Store(maxOpenSegments + 1)
			_ = c.fetch(ctx, es[1], nil)
		}},
		"blob path":    {&c.segs.mu, func(ctx context.Context) { c.blobPath(ctx, es[0].SHA) }},
		"cached tree":  {&c.Trees.mu, func(ctx context.Context) { c.CachedTree(ctx, gitpack.SHA{2}) }},
		"tree fetched": {&c.Trees.mu, func(ctx context.Context) { c.Trees.finish(ctx, gitpack.SHA{1}, nil, false) }},
		"release":      {&c.mu, func(ctx context.Context) { (&flight{c: c, ctx: ctx, chs: flying}).release(es[0].SHA) }},
		"finish":       {&c.mu, func(ctx context.Context) { (&flight{c: c, ctx: ctx}).finish(nil, 0) }},
	} {
		ctx, ot := tel.NewOpTrace(t.Context())
		step.mu.Lock()
		step.run(freesLock{ctx, &sync.Once{}, step.mu})
		if got := ot.Times(); got.Waits[tel.WaitLock] <= 0 {
			t.Errorf("%s: an operation that found the lock taken reports %+v, want a lock wait", name, got)
		}
	}
}

func TestACanceledWaitForATreeIsInTheTrace(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		c, _ := opTraceCache(t, 0, nil)
		c.Trees.claim(t.Context(), gitpack.SHA{1})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		ctx, ot := tel.NewOpTrace(ctx)
		if _, err := c.Tree(ctx, gitpack.SHA{1}); err == nil || ot.Times().Waits[tel.WaitFetch] != time.Second {
			t.Errorf("a wait that ended after 1s gave %v and %+v, want an error and 1s of fetch wait", err, ot.Times())
		}
	})
}

func TestAStoreCallThatStillRunsIsInTheTrace(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, ot := tel.NewOpTrace(t.Context())
		ctx, cl := (&HTTPStore{}).begin(ctx, "vcs.client.blobs.stream", "/v1/vcs/blobs/stream")
		time.Sleep(3 * time.Second)
		if got := ot.Times(); got.Running != 1 || got.RunningFor != 3*time.Second || got.Store != 0 {
			t.Errorf("during the call the trace has %+v, want one call that runs for 3s", got)
		}
		_ = cl.end(ctx, 0, nil)
		if got := ot.Times(); got.Running != 0 || got.Store != 3*time.Second {
			t.Errorf("after the call the trace has %+v, want 3s of store time", got)
		}
	})
}
