package server

import (
	"context"
	"testing"

	"github.com/majorcontext/motte/internal/store"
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
