package store_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"go.majorcontext.com/motte/internal/bucket"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
)

func TestTwoDrainsOfOneRepoRetireOnceAndLeaveTheUsageRight(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := t.Context()
	if _, err := w.meta.Claim(ctx, "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	limits := smallstore.Limits{WorkspaceBodies: 10, WorkspaceBytes: 1 << 20, RepoBodies: 1, RepoBytes: 1 << 20}
	commit := func(id string, expect int64) error {
		blob := []byte("inline " + id + "\n")
		body := store.EncodeInline(gitpack.Blob, blob)
		_, err := w.meta.CommitSmall(ctx, smallstore.Commit{
			Workspace: "ws1", Epoch: 1, Repo: repo.String(), ID: id, Digest: "d" + id, Expect: expect,
			Heads: []string{fmt.Sprintf("%032x", expect+1)}, Body: body,
			Items:  []smallstore.Item{{Key: smallstore.Key{Kind: store.SmallGit, ID: gitpack.Hash(gitpack.Blob, blob).String()}, Offset: 0, Length: len(body)}},
			Limits: limits, Now: time.Now(), Expires: time.Now().Add(time.Hour),
		})
		return err
	}
	if err := commit("c1", 0); err != nil {
		t.Fatal(err)
	}
	a := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta))
	b := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta))
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i, svc := range []*store.Service{a, b} {
		wg.Go(func() { _, errs[i] = svc.Drain(ctx, repo, store.DrainLimits{Bodies: 10, Bytes: 1 << 20}) })
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if n, err := a.Pending(ctx, repo); err != nil || n != 0 {
		t.Fatalf("pending = %d, %v after two drains", n, err)
	}
	if err := commit("c2", 1); err != nil {
		t.Fatalf("a commit after the drains: %v", err)
	}
	if err := commit("c3", 2); err == nil {
		t.Fatal("a second body fits a cap of one: a double retire left the usage negative")
	}
}

type failRetireOnce struct {
	*sqlite.Store
	failed atomic.Bool
}

func (f *failRetireOnce) SmallRetire(ctx context.Context, repo string, bodies []smallstore.Ref) error {
	if f.failed.CompareAndSwap(false, true) {
		return errors.New("the process ended before the retire")
	}
	return f.Store.SmallRetire(ctx, repo, bodies)
}

func TestADrainThatEndsBeforeItsRetireLeavesTheBodiesAndTheNextOneFinishes(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := t.Context()
	if _, err := w.meta.Claim(ctx, "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	blob := []byte("inline\n")
	body := store.EncodeInline(gitpack.Blob, blob)
	sha := gitpack.Hash(gitpack.Blob, blob)
	_, err := w.meta.CommitSmall(ctx, smallstore.Commit{
		Workspace: "ws1", Epoch: 1, Repo: repo.String(), ID: "c1", Digest: "d1", Heads: []string{"h"}, Body: body,
		Items:  []smallstore.Item{{Key: smallstore.Key{Kind: store.SmallGit, ID: sha.String()}, Offset: 0, Length: len(body)}},
		Limits: smallstore.Limits{WorkspaceBodies: 9, WorkspaceBytes: 1 << 20, RepoBodies: 9, RepoBytes: 1 << 20}, Now: time.Now(), Expires: time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	flaky := &failRetireOnce{Store: w.meta}
	svc := store.New(w.spy, flaky, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(flaky))
	lim := store.DrainLimits{Bodies: 10, Bytes: 1 << 20}
	if _, err := svc.Drain(ctx, repo, lim); err == nil {
		t.Fatal("the drain hid the failed retire")
	}
	if n, _ := svc.Pending(ctx, repo); n != 1 {
		t.Fatalf("pending = %d after the failed retire, want 1: the body is the only copy that a reader trusts", n)
	}
	if _, err := svc.Drain(ctx, repo, lim); err != nil {
		t.Fatal(err)
	}
	if n, _ := svc.Pending(ctx, repo); n != 0 {
		t.Fatalf("pending = %d after the second drain", n)
	}
	r, err := svc.Reader(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	if has, err := r.Has(ctx, []gitpack.SHA{sha}); err != nil || !has[0] {
		t.Fatalf("has = %v, %v after the drains", has, err)
	}
}

func inlineCommit(t *testing.T, w *world, id string, expect int64, pad int) gitpack.SHA {
	t.Helper()
	blob := bytes.Repeat([]byte(id), pad)
	body := store.EncodeInline(gitpack.Blob, blob)
	sha := gitpack.Hash(gitpack.Blob, blob)
	items := []smallstore.Item{{Key: smallstore.Key{Kind: store.SmallGit, ID: sha.String()}, Offset: 0, Length: len(body)}}
	if id == "op" {
		items = append(items, smallstore.Item{Key: smallstore.Key{Workspace: true, Kind: "operations", ID: "00000000000000000000000000000001"}, Offset: 1, Length: 1})
	}
	_, err := w.meta.CommitSmall(t.Context(), smallstore.Commit{
		Workspace: "ws1", Epoch: 1, Repo: repo.String(), ID: id, Digest: "d" + id, Expect: expect, Heads: []string{fmt.Sprintf("%032x", expect+1)}, Body: body, Items: items,
		Limits: smallstore.Limits{WorkspaceBodies: 99, WorkspaceBytes: 1 << 20, RepoBodies: 99, RepoBytes: 1 << 20}, Now: time.Now(), Expires: time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	return sha
}

func TestADrainTakesOnlyTheBodiesThatFitItsByteBound(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := t.Context()
	if _, err := w.meta.Claim(ctx, "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	for i, id := range []string{"a", "b", "c"} {
		inlineCommit(t, w, id, int64(i), 100)
	}
	svc := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta))
	res, err := svc.Drain(ctx, repo, store.DrainLimits{Bodies: 10, Bytes: 250})
	if !errors.Is(err, store.ErrBusy) || res.Bytes != 202 {
		t.Fatalf("drain = %+v, %v; want two bodies of 101 bytes and vcs_busy", res, err)
	}
	if n, _ := svc.Pending(ctx, repo); n != 1 {
		t.Fatalf("pending = %d, want the one body that did not fit", n)
	}
	if res, err := svc.Drain(ctx, repo, store.DrainLimits{Bodies: 10, Bytes: 1}); !errors.Is(err, store.ErrBusy) || res.Bodies != 0 {
		t.Fatalf("a body larger than the allowance = %+v, %v", res, err)
	}
}

type deletedRepo struct{ *sqlite.Store }

func (d deletedRepo) SmallRead(context.Context, string, string, []smallstore.Key) (smallstore.View, error) {
	return smallstore.View{}, meta.ErrRepoDeleted
}

func TestADrainOfADeletedRepoLeavesNoOpInTheBucket(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := t.Context()
	if _, err := w.meta.Claim(ctx, "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	inlineCommit(t, w, "op", 0, 4)
	gone := deletedRepo{w.meta}
	svc := store.New(w.spy, gone, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(gone))
	if _, err := svc.Drain(ctx, repo, store.DrainLimits{Bodies: 10, Bytes: 1 << 20}); !errors.Is(err, meta.ErrRepoDeleted) {
		t.Fatalf("drain = %v, want the deletion", err)
	}
	if keys, err := w.mem.List(ctx, "ops/", "", 10); err != nil || len(keys) != 0 {
		t.Fatalf("op keys after a drain of a deleted repo = %v, %v", keys, err)
	}
}

type unreadablePack struct {
	bucket.Store
	down *atomic.Bool
}

func (u unreadablePack) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if u.down.Load() && strings.HasSuffix(key, ".pack") {
		return nil, errors.New("the pack is unreadable")
	}
	return u.Store.GetRange(ctx, key, off, n)
}

func TestADrainDoesNotRetireABodyWhoseIndexReadsButWhosePackDoesNot(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := t.Context()
	if _, err := w.meta.Claim(ctx, "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	sha := inlineCommit(t, w, "a", 0, 100)
	var down atomic.Bool
	down.Store(true)
	svc := store.New(unreadablePack{w.spy, &down}, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta))
	if _, err := svc.Drain(ctx, repo, store.DrainLimits{Bodies: 10, Bytes: 1 << 20}); err == nil {
		t.Fatal("the drain retired a body whose pack does not read")
	}
	if n, _ := svc.Pending(ctx, repo); n != 1 {
		t.Fatalf("pending = %d, want the body to stay", n)
	}
	down.Store(false)
	if _, err := svc.Drain(ctx, repo, store.DrainLimits{Bodies: 10, Bytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	r, err := svc.Reader(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	if has, err := r.Has(ctx, []gitpack.SHA{sha}); err != nil || !has[0] {
		t.Fatalf("has = %v, %v", has, err)
	}
}

type gatedRead struct {
	*sqlite.Store
	gate <-chan struct{}
}

func (g gatedRead) SmallRead(ctx context.Context, repo, ws string, keys []smallstore.Key) (smallstore.View, error) {
	<-g.gate
	return g.Store.SmallRead(ctx, repo, ws, keys)
}

type missFirstOp struct {
	bucket.Store
	missed chan struct{}
	once   sync.Once
}

func (m *missFirstOp) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "operations") {
		first := false
		m.once.Do(func() { first = true })
		if first {
			close(m.missed)
			return nil, bucket.ErrNotFound
		}
	}
	return m.Store.Get(ctx, key)
}

func TestAnOpThatADrainMovesToTheBucketDuringItsReadIsStillFound(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := t.Context()
	if _, err := w.meta.Claim(ctx, "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	inlineCommit(t, w, "op", 0, 100)
	gate := make(chan struct{})
	miss := &missFirstOp{Store: w.spy, missed: make(chan struct{})}
	reader := store.New(miss, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(gatedRead{w.meta, gate}))
	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		d, err := reader.GetOpIn(ctx, repo, "ws1", store.OpOperation, "00000000000000000000000000000001")
		done <- result{d, err}
	}()
	<-miss.missed
	drainer := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta))
	if _, err := drainer.Drain(ctx, repo, store.DrainLimits{Bodies: 10, Bytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	close(gate)
	if r := <-done; r.err != nil {
		t.Fatalf("op read during a drain = %v, want the op", r.err)
	}
}

func TestAPutOfAnObjectThatOnlyABodyHoldsWritesAPack(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := t.Context()
	if _, err := w.meta.Claim(ctx, "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	svc := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta))
	sha := inlineCommit(t, w, "c1", 0, 8)
	blob := bytes.Repeat([]byte("c1"), 8)
	if _, err := svc.PutObjects(ctx, repo, []gitpack.Object{{Type: gitpack.Blob, Data: blob}}); err != nil {
		t.Fatal(err)
	}
	if st, err := svc.PackStateOf(ctx, repo, []gitpack.SHA{sha}); err != nil || st != store.Packed {
		t.Fatalf("pack state = %v, %v after a put of an object that only a body held, want Packed", st, err)
	}
}

func commitOpBodies(t *testing.T, w *world, bodies int, opID func(i int) int) {
	t.Helper()
	for i := range bodies {
		blob := bytes.Repeat([]byte{byte('a' + i)}, 8)
		body := store.EncodeInline(gitpack.Blob, blob)
		items := []smallstore.Item{
			{Key: smallstore.Key{Kind: store.SmallGit, ID: gitpack.Hash(gitpack.Blob, blob).String()}, Offset: 0, Length: len(body)},
			{Key: smallstore.Key{Workspace: true, Kind: "operations", ID: fmt.Sprintf("%032x", opID(i))}, Offset: 1, Length: 1},
		}
		_, err := w.meta.CommitSmall(t.Context(), smallstore.Commit{
			Workspace: "ws1", Epoch: 1, Repo: repo.String(), ID: fmt.Sprint("c", i), Digest: fmt.Sprint("d", i), Expect: int64(i),
			Heads: []string{fmt.Sprintf("%032x", i+1)}, Body: body, Items: items,
			Limits: smallstore.Limits{WorkspaceBodies: 99, WorkspaceBytes: 1 << 20, RepoBodies: 99, RepoBytes: 1 << 20}, Now: time.Now(), Expires: time.Now().Add(time.Hour),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func opBytes(t *testing.T, w *world, id int) string {
	t.Helper()
	suffix := fmt.Sprintf("%032x", id)
	for _, k := range w.mem.keys() {
		if strings.Contains(k, "operations") && strings.HasSuffix(k, suffix) {
			data, err := w.mem.Get(t.Context(), k)
			if err != nil {
				t.Fatal(err)
			}
			return string(data)
		}
	}
	return ""
}

type failOnce struct {
	bucket.Store
	suffix string
	armed  atomic.Bool
}

func (f *failOnce) Create(ctx context.Context, key string, data []byte) (bool, error) {
	if strings.HasSuffix(key, f.suffix) && f.armed.CompareAndSwap(true, false) {
		return false, errors.New("the bucket refused the write")
	}
	return f.Store.Create(ctx, key, data)
}

type packReads struct {
	bucket.Store
	n atomic.Int64
}

func (p *packReads) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	if strings.HasSuffix(key, ".pack") {
		p.n.Add(1)
	}
	return p.Store.GetRange(ctx, key, off, n)
}

const drainedBodies = 12

func duplicateOfTheFirst(i int) int {
	if i == drainedBodies-1 {
		return 1
	}
	return i + 1
}

func TestADrainOverlapsThePackAndTheOpWritesAndKeepsTheOldestBytesOfADuplicateKey(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	if _, err := w.meta.Claim(t.Context(), "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	commitOpBodies(t, w, drainedBodies, duplicateOfTheFirst)
	reads := &packReads{Store: w.spy}
	svc := store.New(reads, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta))
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		var packs, ops atomic.Int64
		release, packGo := make(chan struct{}), make(chan struct{})
		w.spy.hold = func(key string) chan struct{} {
			switch {
			case strings.HasSuffix(key, ".pack"):
				packs.Add(1)
				return packGo
			case strings.Contains(key, "operations"):
				ops.Add(1)
			default:
				return nil
			}
			return release
		}
		done := make(chan error, 1)
		go func() {
			_, err := svc.Drain(ctx, repo, store.DrainLimits{Bodies: drainedBodies, Bytes: 1 << 20})
			done <- err
		}()
		synctest.Wait()
		inPack, inOps := packs.Load(), ops.Load()
		close(packGo)
		synctest.Wait()
		if reads.n.Load() == 0 {
			t.Error("the read-back of the pack waits for the op writes, want it to run beside them")
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if inPack != 1 || inOps != 7 {
			t.Errorf("%d pack writes and %d op writes in flight before any finished, want 1 and 7: the pack and the ops overlap, 8 writes at most", inPack, inOps)
		}
		if n, err := svc.Pending(ctx, repo); err != nil || n != 0 {
			t.Errorf("pending = %d, %v after the drain", n, err)
		}
		if got := opBytes(t, w, 1); got != "a" {
			t.Errorf("duplicate key holds %q, want the bytes of the oldest body", got)
		}
		if n := ops.Load(); n != drainedBodies-1 {
			t.Errorf("%d op writes for %d bodies with one duplicate key, want %d", n, drainedBodies, drainedBodies-1)
		}
	})
}

func TestAHintCannotTakeTheSlotBetweenARefWriteThatCancelledItAndItsWait(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	if _, err := w.meta.Claim(t.Context(), "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	commitOpBodies(t, w, 3, duplicateOfTheFirst)
	svc := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta))
	synctest.Test(t, func(t *testing.T) {
		lim := store.DrainLimits{Bodies: 10, Bytes: 1 << 20}
		w.spy.hold = func(key string) chan struct{} {
			if strings.Contains(key, "operations") {
				return make(chan struct{})
			}
			return nil
		}
		first := make(chan struct{})
		go func() {
			lim := lim
			lim.Trigger = store.TriggerHint
			_, _ = svc.Drain(t.Context(), repo, lim)
			close(first)
		}()
		synctest.Wait()
		var second store.DrainResult
		store.SetDrainGap(svc, func() {
			<-first
			w.spy.hold = nil
			lim := lim
			lim.Trigger = store.TriggerHint
			second, _ = svc.Drain(t.Context(), repo, lim)
		})
		lim.Trigger = store.TriggerRef
		res, err := svc.Drain(t.Context(), repo, lim)
		if err != nil {
			t.Fatal(err)
		}
		if second.Bodies != 0 {
			t.Errorf("a second hint drained %d bodies while the ref write was queued, want it refused", second.Bodies)
		}
		if res.Bodies != 3 {
			t.Errorf("the ref write drained %d bodies, want 3", res.Bodies)
		}
	})
}

func TestAVerifyThatFailsWhileOpWritesAreInFlightRetiresNothingStartsNoOpAfterItAndItsRetryFinishes(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	if _, err := w.meta.Claim(t.Context(), "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	commitOpBodies(t, w, drainedBodies, duplicateOfTheFirst)
	var down atomic.Bool
	down.Store(true)
	slow := &holdFailedEnd{}
	svc := store.New(unreadablePack{w.spy, &down}, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta), store.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(slow))))
	synctest.Test(t, func(t *testing.T) {
		slow.gate = make(chan struct{})
		var ops atomic.Int64
		release, packGo := make(chan struct{}), make(chan struct{})
		w.spy.hold = func(key string) chan struct{} {
			switch {
			case strings.HasSuffix(key, ".pack"):
				return packGo
			case strings.Contains(key, "operations"):
				ops.Add(1)
				return release
			}
			return nil
		}
		done := make(chan error, 1)
		go func() {
			_, err := svc.Drain(t.Context(), repo, store.DrainLimits{Bodies: drainedBodies, Bytes: 1 << 20})
			done <- err
		}()
		synctest.Wait()
		close(packGo)
		synctest.Wait()
		close(release)
		synctest.Wait()
		close(slow.gate)
		if err := <-done; !errors.Is(err, store.ErrBusy) {
			t.Errorf("drain = %v, want the busy error of the read-back", err)
		}
		if n := ops.Load(); n != 7 {
			t.Errorf("%d op writes started, want the 7 that were in flight when the read-back failed", n)
		}
		if n, _ := svc.Pending(t.Context(), repo); n != drainedBodies {
			t.Errorf("pending = %d, want all %d bodies kept", n, drainedBodies)
		}
		if got := opBytes(t, w, 2); got != "b" {
			t.Errorf("an op whose write finished holds %q after the failed read-back, want its bytes kept", got)
		}
		down.Store(false)
		w.spy.hold = nil
		if _, err := svc.Drain(t.Context(), repo, store.DrainLimits{Bodies: drainedBodies, Bytes: 1 << 20}); err != nil {
			t.Fatal(err)
		}
		if n, _ := svc.Pending(t.Context(), repo); n != 0 {
			t.Errorf("pending = %d after the retry, want 0", n)
		}
	})
}

type holdVerifyStart struct {
	sdktrace.SpanProcessor
	gate chan struct{}
}

func (h *holdVerifyStart) OnStart(_ context.Context, sp sdktrace.ReadWriteSpan) {
	if strings.HasSuffix(sp.Name(), ".verify") {
		<-h.gate
	}
}
func (h *holdVerifyStart) OnEnd(sdktrace.ReadOnlySpan)      {}
func (h *holdVerifyStart) Shutdown(context.Context) error   { return nil }
func (h *holdVerifyStart) ForceFlush(context.Context) error { return nil }

func TestAnOpThatFailsWhileTheReadBackSpanStartsKeepsItsErrorAndSkipsTheReadBack(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	if _, err := w.meta.Claim(t.Context(), "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	commitOpBodies(t, w, drainedBodies, duplicateOfTheFirst)
	bad := &failOnce{Store: w.mem, suffix: fmt.Sprintf("%032x", 1)}
	bad.armed.Store(true)
	w.spy.Store = bad
	var down atomic.Bool
	down.Store(true)
	reads := &packReads{Store: unreadablePack{w.spy, &down}}
	slow := &holdVerifyStart{}
	svc := store.New(reads, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta), store.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(slow))))
	synctest.Test(t, func(t *testing.T) {
		slow.gate = make(chan struct{})
		release := make(chan struct{})
		w.spy.hold = func(key string) chan struct{} {
			if strings.Contains(key, "operations") {
				return release
			}
			return nil
		}
		done := make(chan error, 1)
		go func() {
			_, err := svc.Drain(t.Context(), repo, store.DrainLimits{Bodies: drainedBodies, Bytes: 1 << 20})
			done <- err
		}()
		synctest.Wait()
		close(release)
		synctest.Wait()
		close(slow.gate)
		err := <-done
		if err == nil || !strings.Contains(err.Error(), "refused the write") || errors.Is(err, store.ErrBusy) {
			t.Errorf("drain = %v, want the error of the failed op write and not the busy error of the read-back", err)
		}
		if n := reads.n.Load(); n != 0 {
			t.Errorf("%d pack reads, want the read-back skipped once an op write had failed", n)
		}
	})
}

type holdFailedEnd struct {
	sdktrace.SpanProcessor
	gate chan struct{}
}

func (h *holdFailedEnd) OnStart(context.Context, sdktrace.ReadWriteSpan) {}
func (h *holdFailedEnd) OnEnd(sp sdktrace.ReadOnlySpan) {
	if sp.Status().Code == codes.Error {
		<-h.gate
	}
}
func (h *holdFailedEnd) Shutdown(context.Context) error   { return nil }
func (h *holdFailedEnd) ForceFlush(context.Context) error { return nil }

func TestADrainThatFailsRetiresNothingStartsNoWriteAfterTheFailureAndItsRetryFinishes(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	if _, err := w.meta.Claim(t.Context(), "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	commitOpBodies(t, w, drainedBodies, duplicateOfTheFirst)
	bad := &failOnce{Store: w.mem, suffix: fmt.Sprintf("%032x", 1)}
	bad.armed.Store(true)
	w.spy.Store = bad
	slow := &holdFailedEnd{}
	reads := &packReads{Store: w.spy}
	svc := store.New(reads, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta), store.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(slow))))
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		slow.gate = make(chan struct{})
		var ops atomic.Int64
		first, rest := make(chan struct{}), make(chan struct{})
		w.spy.hold = func(key string) chan struct{} {
			switch {
			case strings.Contains(key, "operations") && strings.HasSuffix(key, bad.suffix):
				ops.Add(1)
				return first
			case strings.Contains(key, "operations"):
				ops.Add(1)
				return rest
			case strings.HasSuffix(key, ".pack"):
				return rest
			}
			return nil
		}
		done := make(chan error, 1)
		go func() {
			_, err := svc.Drain(ctx, repo, store.DrainLimits{Bodies: drainedBodies, Bytes: 1 << 20})
			done <- err
		}()
		synctest.Wait()
		close(first)
		synctest.Wait()
		close(rest)
		synctest.Wait()
		close(slow.gate)
		err := <-done
		if err == nil || !strings.Contains(err.Error(), "refused the write") {
			t.Errorf("drain = %v, want the error of the failed write", err)
		}
		if n := ops.Load(); n != 7 {
			t.Errorf("%d op writes started, want the 7 that were in flight and none after the failure", n)
		}
		if n := reads.n.Load(); n != 0 {
			t.Errorf("%d pack reads after an op write failed, want the read-back skipped", n)
		}
		if n, _ := svc.Pending(ctx, repo); n != drainedBodies {
			t.Errorf("pending = %d after a failed drain, want all %d bodies", n, drainedBodies)
		}
		if got := opBytes(t, w, 2); got != "b" {
			t.Errorf("an op whose write succeeded holds %q after the failed drain, want its bytes kept", got)
		}
		w.spy.hold = nil
		if _, err := svc.Drain(ctx, repo, store.DrainLimits{Bodies: drainedBodies, Bytes: 1 << 20}); err != nil {
			t.Fatal(err)
		}
		if n, _ := svc.Pending(ctx, repo); n != 0 {
			t.Errorf("pending = %d after the retry", n)
		}
		if got := opBytes(t, w, 1); got != "a" {
			t.Errorf("duplicate key holds %q after the retry, want the bytes of the oldest body", got)
		}
	})
}

type firstOpFails struct {
	bucket.Store
	attempts atomic.Int64
}

func (f *firstOpFails) Create(ctx context.Context, key string, data []byte) (bool, error) {
	if strings.Contains(key, "/operations/") && f.attempts.Add(1) == 1 {
		return false, errors.New("the bucket refused the write")
	}
	return f.Store.Create(ctx, key, data)
}

type holdLaterStarts struct {
	sdktrace.SpanProcessor
	gate    chan struct{}
	started atomic.Int64
}

func (h *holdLaterStarts) OnStart(_ context.Context, sp sdktrace.ReadWriteSpan) {
	if strings.HasSuffix(sp.Name(), ".op") && h.started.Add(1) > 1 {
		<-h.gate
	}
}
func (h *holdLaterStarts) OnEnd(sdktrace.ReadOnlySpan)      {}
func (h *holdLaterStarts) Shutdown(context.Context) error   { return nil }
func (h *holdLaterStarts) ForceFlush(context.Context) error { return nil }

func TestAnOpWhoseSpanStartsAfterAnotherOpFailedStartsNoWrite(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	if _, err := w.meta.Claim(t.Context(), "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	commitOpBodies(t, w, 3, func(i int) int { return i + 1 })
	bad := &firstOpFails{Store: w.mem}
	w.spy.Store = bad
	slow := &holdLaterStarts{}
	svc := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta), store.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(slow))))
	synctest.Test(t, func(t *testing.T) {
		slow.gate = make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, err := svc.Drain(t.Context(), repo, store.DrainLimits{Bodies: 3, Bytes: 1 << 20})
			done <- err
		}()
		synctest.Wait()
		close(slow.gate)
		if err := <-done; err == nil || !strings.Contains(err.Error(), "refused the write") {
			t.Errorf("drain = %v, want the error of the op that failed", err)
		}
		if n := bad.attempts.Load(); n != 1 {
			t.Errorf("%d op writes started, want the one that failed and none after it", n)
		}
	})
}

type gatedReads struct {
	bucket.Store
	gate chan struct{}
}

func (g *gatedReads) Get(ctx context.Context, key string) ([]byte, error) {
	<-g.gate
	return g.Store.Get(ctx, key)
}

func (g *gatedReads) GetRange(ctx context.Context, key string, off, n int64) ([]byte, error) {
	<-g.gate
	return g.Store.GetRange(ctx, key, off, n)
}

func TestAnOpThatFailsWhileThePackLookupWaitsLeavesNoPackWriteAndItsErrorIsTheOne(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	if _, err := w.meta.Claim(t.Context(), "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	w.push(1)
	commitOpBodies(t, w, 3, func(i int) int { return i + 1 })
	bad := &failOnce{Store: w.mem, suffix: fmt.Sprintf("%032x", 1)}
	bad.armed.Store(true)
	reads := &gatedReads{Store: bad}
	w.spy.Store = reads
	slow := &holdFailedEnd{}
	svc := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta), store.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(slow))))
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		slow.gate = make(chan struct{})
		gate := make(chan struct{})
		reads.gate = gate
		var packs atomic.Int64
		w.spy.hold = func(key string) chan struct{} {
			if strings.HasSuffix(key, ".pack") {
				packs.Add(1)
			}
			return nil
		}
		done := make(chan error, 1)
		go func() {
			_, err := svc.Drain(ctx, repo, store.DrainLimits{Bodies: 3, Bytes: 1 << 20})
			done <- err
		}()
		synctest.Wait()
		close(gate)
		synctest.Wait()
		close(slow.gate)
		err := <-done
		if err == nil || !strings.Contains(err.Error(), "refused the write") {
			t.Errorf("drain = %v, want the error of the op that failed", err)
		}
		if n := packs.Load(); n != 0 {
			t.Errorf("%d pack writes started after the failure, want none", n)
		}
	})
}

func TestADrainKeepsTheKeysOfOpsApartByKindAndByWorkspace(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	ctx := t.Context()
	for i, ws := range []string{"ws1", "ws2"} {
		if _, err := w.meta.Claim(ctx, ws, 1, fmt.Sprint("o", i), repo.String()); err != nil {
			t.Fatal(err)
		}
	}
	id := fmt.Sprintf("%032x", 5)
	type put struct{ ws, kind, data string }
	gen := map[string]int64{}
	for i, p := range []put{{"ws1", "operations", "a"}, {"ws1", "views", "b"}, {"ws2", "operations", "c"}, {"ws1", "operations", "d"}} {
		blob := bytes.Repeat([]byte(p.data), 8)
		body := store.EncodeInline(gitpack.Blob, blob)
		_, err := w.meta.CommitSmall(ctx, smallstore.Commit{
			Workspace: p.ws, Epoch: 1, Repo: repo.String(), ID: fmt.Sprint("c", i), Digest: fmt.Sprint("d", i), Expect: gen[p.ws],
			Heads: []string{fmt.Sprintf("%032x", i+1)}, Body: body,
			Items: []smallstore.Item{
				{Key: smallstore.Key{Kind: store.SmallGit, ID: gitpack.Hash(gitpack.Blob, blob).String()}, Offset: 0, Length: len(body)},
				{Key: smallstore.Key{Workspace: true, Kind: p.kind, ID: id}, Offset: 1, Length: 1},
			},
			Limits: smallstore.Limits{WorkspaceBodies: 99, WorkspaceBytes: 1 << 20, RepoBodies: 99, RepoBytes: 1 << 20}, Now: time.Now(), Expires: time.Now().Add(time.Hour),
		})
		if err != nil {
			t.Fatal(err)
		}
		gen[p.ws]++
	}
	svc := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta))
	if _, err := svc.Drain(ctx, repo, store.DrainLimits{Bodies: 10, Bytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{"ops/ws1/operations/" + id: "a", "ops/ws1/views/" + id: "b", "ops/ws2/operations/" + id: "c"} {
		if got, err := w.mem.Get(ctx, key); err != nil || string(got) != want {
			t.Errorf("%s = %q, %v, want %q", key, got, err, want)
		}
	}
	if n := w.spy.writes.Load(); n < 4 {
		t.Errorf("%d bucket writes, want the pack and the three distinct op keys", n)
	}
}

func TestADrainRecordsItsStageSpansUnderItsSpanWithStageAttributesAndBoundsTheOpSpans(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	if _, err := w.meta.Claim(t.Context(), "ws1", 1, "o1", repo.String()); err != nil {
		t.Fatal(err)
	}
	commitOpBodies(t, w, drainedBodies, func(i int) int { return i + 1 })
	spans := tracetest.NewInMemoryExporter()
	svc := store.New(w.spy, w.meta, store.WithClock(w.clock), store.WithGrace(grace), store.WithSmall(w.meta), store.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(spans))))
	ctx, _ := store.WithStats(t.Context())
	if _, err := svc.Drain(ctx, repo, store.DrainLimits{Bodies: drainedBodies, Bytes: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	count := map[string]int{}
	var parent tracetest.SpanStub
	attrs := map[string]map[string]int64{}
	for _, sp := range spans.GetSpans() {
		count[sp.Name]++
		if sp.Name == "vcs.small.drain" {
			parent = sp
		}
		attrs[sp.Name] = map[string]int64{}
		for _, kv := range sp.Attributes {
			attrs[sp.Name][string(kv.Key)] = kv.Value.AsInt64()
		}
	}
	for name, n := range map[string]int{"vcs.small.drain": 1, "vcs.small.drain.pack": 1, "vcs.small.drain.op": 8, "vcs.small.drain.verify": 1, "vcs.small.drain.retire": 1} {
		if count[name] != n {
			t.Errorf("%d %q spans, want %d", count[name], name, n)
		}
	}
	for _, sp := range spans.GetSpans() {
		if sp.Name == "vcs.small.drain" {
			continue
		}
		if sp.Parent.SpanID() != parent.SpanContext.SpanID() {
			t.Errorf("%q has the wrong parent", sp.Name)
		}
		for _, kv := range sp.Attributes {
			if k := string(kv.Key); k == "objects" || k == "bytes" || k == "range_reads" || !strings.HasPrefix(k, "stage.") {
				t.Errorf("%q has the attribute %q, want stage attributes only", sp.Name, k)
			}
		}
	}
	if got := attrs["vcs.small.drain.pack"]; got["stage.objects"] != drainedBodies || got["stage.written"] != drainedBodies || got["stage.bytes"] != 8*drainedBodies {
		t.Errorf("pack attributes = %v, want %d objects, all written, %d bytes", got, drainedBodies, 8*drainedBodies)
	}
	if got := attrs["vcs.small.drain"]; got["stage.op_writes"] != drainedBodies || got["stage.op_bytes"] != drainedBodies {
		t.Errorf("drain attributes = %v, want %d op writes of 1 byte", got, drainedBodies)
	}
}
