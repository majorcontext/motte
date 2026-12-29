package server_test

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/bucket/mem"
	"go.majorcontext.com/motte/internal/server"
	"go.majorcontext.com/motte/meta/sqlite"
)

func TestMetricsApartLeaveTheServiceListener(t *testing.T) {
	t.Parallel()
	db, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	srv := server.New(server.Config{MetricsApart: true, Meta: db, Bucket: mem.New(), Verifier: grant.NewVerifier()})
	t.Cleanup(srv.Close)
	get := func(h http.Handler) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		return rec
	}
	if got := get(srv.Handler()); got.Code != http.StatusNotFound {
		t.Errorf("GET /metrics of the service = %d, want 404", got.Code)
	}
	if got := get(srv.Metrics()); got.Code != http.StatusOK || !strings.Contains(got.Body.String(), "go_goroutines") {
		t.Errorf("GET /metrics apart = %d without the metrics", got.Code)
	}
}
