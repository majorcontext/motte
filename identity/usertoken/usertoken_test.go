package usertoken_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"go.majorcontext.com/motte/identity"
	"go.majorcontext.com/motte/identity/identitytest"
	"go.majorcontext.com/motte/identity/usertoken"
)

var _ identity.Verifier = usertoken.Verifier{}

type memStore map[string]usertoken.Record

func (m memStore) TokenByHash(_ context.Context, hash string) (usertoken.Record, error) {
	if t, ok := m[hash]; ok {
		return t, nil
	}
	return usertoken.Record{}, errors.New("unknown token")
}

func TestConformance(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_000_000, 0)
	identitytest.Run(t, func(t *testing.T) identitytest.Fixture {
		store := memStore{}
		issue := func(exp time.Time, revoked bool) *http.Request {
			tok, _, hash, err := usertoken.New()
			if err != nil {
				t.Fatal(err)
			}
			rec := usertoken.Record{Principal: "dev@example.test", Scope: identity.ScopeRead, Repos: []string{"native:repo_A"}, ExpiresAt: exp}
			if revoked {
				rec.RevokedAt = now
			}
			store[hash] = rec
			r, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)
			r.SetBasicAuth("x", tok)
			return r
		}
		forged, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)
		forged.SetBasicAuth("x", usertoken.Prefix+"forged")
		return identitytest.Fixture{
			Verifier: usertoken.Verifier{Store: store, Now: func() time.Time { return now }, Token: func(r *http.Request) string { _, p, _ := r.BasicAuth(); return p }},
			Subject:  "dev@example.test",
			Valid:    func() *http.Request { return issue(now.Add(time.Hour), false) },
			Expired:  func() *http.Request { return issue(now.Add(-time.Second), false) },
			Revoked:  func() *http.Request { return issue(time.Time{}, true) },
			Forged:   func() *http.Request { return forged }}
	})
}

type countingStore struct {
	memStore
	reads int
}

func (c *countingStore) TokenByHash(ctx context.Context, hash string) (usertoken.Record, error) {
	c.reads++
	return c.memStore.TokenByHash(ctx, hash)
}

func TestATextThatIsNoTokenReadsNoStore(t *testing.T) {
	t.Parallel()
	tok, _, _, err := usertoken.New()
	if err != nil {
		t.Fatal(err)
	}
	store := &countingStore{}
	text := ""
	v := usertoken.Verifier{Store: store, Now: time.Now, Token: func(*http.Request) string { return text }}
	r, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)
	for _, text = range []string{"", usertoken.Prefix, tok[:len(tok)-1], tok + "A", tok[:len(tok)-1] + "=", tok[:len(tok)-1] + "\n", tok[:10] + "+" + tok[11:], "x" + tok} {
		if _, err := v.Lookup(r); err == nil || store.reads != 0 {
			t.Errorf("%q: %v after %d reads, want a refusal with no read", text, err, store.reads)
		}
	}
	text = tok
	if _, err := v.Lookup(r); err == nil || store.reads != 1 {
		t.Errorf("an unknown token: %v after %d reads, want a refusal after one read", err, store.reads)
	}
}
