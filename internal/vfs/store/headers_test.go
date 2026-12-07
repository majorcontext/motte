package store_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
)

// A request that leaves without the configured header is refused at an edge that checks it; one that leaves with the
// header in place of the grant is refused by the service.
func TestARequestCarriesTheConfiguredHeadersAndKeepsTheGrant(t *testing.T) {
	t.Parallel()
	got := make(chan http.Header, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got <- r.Header.Clone()
		http.Error(w, "{}", http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant("g1"), Headers: http.Header{"X-Edge-Id": {"id1"}, "Authorization": {"Bearer other"}}}
	sha := gitpack.Hash(gitpack.Blob, nil)
	_, _, _ = st.Commit(t.Context(), sha)
	_, _ = st.Has(t.Context(), []gitpack.SHA{sha})
	for range 2 {
		h := <-got
		if h.Get("X-Edge-Id") != "id1" || h.Get("Authorization") != "Bearer g1" {
			t.Errorf("headers = %v, want X-Edge-Id id1 and the grant", h)
		}
	}
}

func TestParseHeaders(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		in   string
		want http.Header
		bad  bool
	}{
		{"A: 1\n\n  B-C:  two words \n", http.Header{"A": {"1"}, "B-C": {"two words"}}, false},
		{"A: x\nA: y\n", http.Header{"A": {"x", "y"}}, false},
		{"A 1\n", nil, true},
		{": 1\n", nil, true},
	} {
		got, err := store.ParseHeaders(strings.NewReader(c.in))
		if (err != nil) != c.bad || len(got) != len(c.want) || strings.Join(got["B-C"], "") != strings.Join(c.want["B-C"], "") || strings.Join(got["A"], ",") != strings.Join(c.want["A"], ",") {
			t.Errorf("ParseHeaders(%q) = %v, %v, want %v bad=%v", c.in, got, err, c.want, c.bad)
		}
	}
}
