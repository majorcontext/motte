package server_test

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"go.majorcontext.com/motte/internal/bucket/mem"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta/sqlite"
)

func maintServer(t *testing.T, workers int) *server.Server {
	t.Helper()
	m, err := sqlite.Open(t.Context(), ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return server.New(server.Config{Meta: m, Bucket: mem.New(), Compaction: server.CompactionConfig{Workers: workers}})
}

func repoList(names ...string) []store.Repo {
	var out []store.Repo
	for _, n := range names {
		out = append(out, store.Repo{Prefix: "native", Path: n})
	}
	return out
}

func TestMaintenanceRunsAtMostItsWorkersAtOnce(t *testing.T) {
	t.Parallel()
	srv := maintServer(t, 2)
	synctest.Test(t, func(t *testing.T) {
		var cur, peak atomic.Int32
		release := make(chan struct{})
		server.SetMaintain(srv, func(ctx context.Context, _ store.Repo, _ store.Budgets) (store.Result, error) {
			n := cur.Add(1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			<-release
			cur.Add(-1)
			return store.Result{}, nil
		})
		done := make(chan struct{})
		go func() { server.MaintainRepos(srv, t.Context(), repoList("a", "b", "c", "d", "e")); close(done) }()
		synctest.Wait()
		if cur.Load() != 2 {
			t.Fatalf("%d repositories in maintenance at once, want 2", cur.Load())
		}
		close(release)
		<-done
		if peak.Load() != 2 {
			t.Fatalf("peak %d", peak.Load())
		}
	})
}

func TestMaintenanceVisitsUnfinishedAndLargeRepositoriesFirst(t *testing.T) {
	t.Parallel()
	srv := maintServer(t, 1)
	var mu sync.Mutex
	var order []string
	results := map[string]store.Result{"a": {Layers: 3}, "b": {Yielded: true, Layers: 1}, "c": {Layers: 9}}
	server.SetMaintain(srv, func(_ context.Context, r store.Repo, _ store.Budgets) (store.Result, error) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, r.Path)
		return results[r.Path], nil
	})
	server.MaintainRepos(srv, t.Context(), repoList("a", "b", "c"))
	order = nil
	server.MaintainRepos(srv, t.Context(), repoList("a", "b", "c", "d"))
	if want := []string{"d", "b", "c", "a"}; !slices.Equal(order, want) {
		t.Fatalf("order %v, want %v: a repository never seen, then one that yielded, then by layers", order, want)
	}
}

func TestMaintenanceAsksForAnotherPassSoonAfterAYield(t *testing.T) {
	t.Parallel()
	srv := maintServer(t, 1)
	server.SetMaintain(srv, func(_ context.Context, r store.Repo, _ store.Budgets) (store.Result, error) {
		return store.Result{Yielded: r.Path == "b"}, nil
	})
	if !server.MaintainRepos(srv, t.Context(), repoList("a", "b")) {
		t.Fatal("a pass with a yielded repository did not ask for an early pass")
	}
	if server.MaintainRepos(srv, t.Context(), repoList("a")) {
		t.Fatal("a pass without a yield asked for an early pass")
	}
}

func TestMaintenanceForgetsARepositoryThatNoLongerHasAManifest(t *testing.T) {
	t.Parallel()
	srv := maintServer(t, 1)
	var order []string
	server.SetMaintain(srv, func(_ context.Context, r store.Repo, _ store.Budgets) (store.Result, error) {
		order = append(order, r.Path)
		return store.Result{Yielded: r.Path == "b"}, nil
	})
	server.MaintainRepos(srv, t.Context(), repoList("a", "b"))
	server.CompactPass(srv, t.Context())
	order = nil
	server.MaintainRepos(srv, t.Context(), repoList("a", "b"))
	if want := []string{"a", "b"}; !slices.Equal(order, want) {
		t.Fatalf("order %v, want %v: the state of a repository that has no manifest was kept", order, want)
	}
}
