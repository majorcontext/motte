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
	"time"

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
