package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"sync"
	"testing"

	"golang.org/x/sync/semaphore"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

// HoldBudget takes n bytes of the memory budget of s until the test ends.
func HoldBudget(t testing.TB, s *Server, n int64) {
	t.Helper()
	release, err := s.objects.Reserve(t.Context(), n)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(release)
}

// HoldChunkPlace takes the place of repo for a layer chunk until the test ends.
func HoldChunkPlace(t testing.TB, s *Server, repo string) {
	t.Helper()
	leave, err := s.chunkPuts.enter(t.Context(), repo)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(leave)
}

func QueueReserve(t testing.TB, s *Server, n int64) (done <-chan struct{}) {
	t.Helper()
	ch := make(chan struct{})
	go func() {
		defer close(ch)
		if release, err := s.objects.Reserve(t.Context(), n); err == nil {
			release()
		}
	}()
	for {
		release, ok := s.objects.TryReserve(1)
		if !ok {
			return ch
		}
		release()
		runtime.Gosched()
	}
}

// WaitBulk returns when bulk requests hold their whole share.
func WaitBulk(s *Server) { waitFull(s.memory.bulk) }

// WaitHeads returns when the streams before their first blob hold their whole share.
func WaitHeads(s *Server) { waitFull(s.memory.heads) }

// WaitReaders returns when every place of a large upload is taken.
func WaitReaders(s *Server) {
	for len(s.readers.all) < cap(s.readers.all) {
		runtime.Gosched()
	}
}

func waitFull(share *semaphore.Weighted) {
	for share.TryAcquire(reserveBlobs) {
		share.Release(reserveBlobs)
		runtime.Gosched()
	}
}

// SetSweepRows sets the page of rows that a sweep pass purges. Zero restores the default.
func SetSweepRows(s *Server, n int) { s.sweepPage.Store(int64(n)) }

// CacheStats returns the cache counters of the object service of s.
func CacheStats(s *Server) store.CacheStats { return s.objects.CacheStats() }

// BudgetFree reports whether the whole memory budget of s is free: it takes all of it, and fails when the ctx ends first.
func BudgetFree(ctx context.Context, s *Server) error {
	release, err := s.objects.Reserve(ctx, store.MemoryBudget)
	if err != nil {
		return err
	}
	release()
	return nil
}

type Route struct {
	Pattern string
	Scopes  []grant.Scope
}

func Routes(s *Server) []Route {
	out := make([]Route, len(s.routes))
	for i, r := range s.routes {
		out[i] = Route{Pattern: r.pattern, Scopes: slices.Clone(r.scopes)}
	}
	return out
}

func SetMaintain(s *Server, f func(context.Context, store.Repo, store.Budgets) (store.Result, error)) {
	s.maintain = f
}

func MaintainRepos(s *Server, ctx context.Context, repos []store.Repo) bool {
	return s.maintainRepos(ctx, repos)
}

func CompactPass(s *Server, ctx context.Context) bool { return s.compactPass(ctx) }

func IndexSearch(s *Server, ctx context.Context, repoText, ref string, gen int64, tip string) error {
	repo, err := store.ParseRepo(repoText)
	if err != nil {
		return err
	}
	sha, err := gitpack.ParseSHA(tip)
	if err != nil {
		return err
	}
	s.indexSearch(ctx, repo, ref, gen, sha)
	return nil
}

func SetSearchRunLimit(s *Server, n int64) { s.searchRunLimit = n }

func SetScratchFree(s *Server, free func(dir string) (int64, error)) { s.scratch.free = free }

func ScratchFilesMade(s *Server) int64 { return s.scratch.made.Load() }

func StarveSearchJobs(t testing.TB, s *Server) (release func()) {
	t.Helper()
	rel, ok := s.objects.TryReserve(store.MemoryBudget - searchJobBytes + 1)
	if !ok {
		t.Fatal("the budget is in use")
	}
	return sync.OnceFunc(rel)
}

// BudgetWaited reports whether a request of s waits for the memory budget: a waiter makes every other take fail.
func BudgetWaited(s *Server) bool {
	release, ok := s.objects.TryReserve(1)
	if ok {
		release()
	}
	return !ok
}

func PanicInHistoryRequest(s *Server) {
	r := httptest.NewRequest(http.MethodGet, "/v1/vcs/log/x", nil)
	q := s.newHistReq(r, "log")
	defer func() { _ = recover() }()
	_ = q.serve(func() error {
		if err := q.mem.take(r.Context(), r, historyFirst); err != nil {
			return err
		}
		panic("handler")
	})
}

func BudgetIsFree(s *Server) bool {
	release, ok := s.objects.TryReserve(store.MemoryBudget)
	if ok {
		release()
	}
	return ok
}

// WaitCallers returns the number of callers when n requests hold or wait for a small share, or when a request waits for
// the budget.
func WaitCallers(s *Server, n int) (callers int) {
	g := s.memory.callerSmall
	for in := 0; in < n && !BudgetWaited(s); runtime.Gosched() {
		g.mu.Lock()
		in, callers = 0, len(g.uses)
		for _, u := range g.uses {
			in += u.users
		}
		g.mu.Unlock()
	}
	return callers
}
