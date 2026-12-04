package server

import (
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

// OpCacheUsed returns the charge of the op log cache of s.
func OpCacheUsed(s *Server) int64 { return s.objects.(interface{ OpCacheUsed() int64 }).OpCacheUsed() }
