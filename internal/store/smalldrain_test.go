package store_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/internal/store"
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
