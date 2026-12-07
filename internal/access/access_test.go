package access_test

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/identity"
	"github.com/majorcontext/motte/identity/usertoken"
	"github.com/majorcontext/motte/internal/access"
)

type fixed identity.Principal

func (f fixed) Verify(*http.Request) (identity.Principal, error) { return identity.Principal(f), nil }

type store map[string]usertoken.Record

func (s store) TokenByHash(_ context.Context, hash string) (usertoken.Record, error) {
	if r, ok := s[hash]; ok {
		return r, nil
	}
	return usertoken.Record{}, errors.New("unknown")
}

func TestHumanTurnsAScopeIntoClaims(t *testing.T) {
	t.Parallel()
	exp := time.Unix(2_000_000, 0)
	h := access.Human{Verifier: fixed{Subject: "a@b.test", Email: "a@b.test", EmailVerified: true, Exp: exp}, Rules: identity.Rules{
		{Principals: []string{"a@b.test"}, Repos: []string{"r"}, Scope: identity.ScopeWrite},
		{Principals: []string{"a@b.test"}, Scope: identity.ScopeAdmin}}}
	r, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)
	if c, err := h.Authenticate(r, "r"); err != nil || c.Scope != grant.ScopeWrite || c.Repo != "r" || c.Subject != "a@b.test" || c.Exp != exp.Unix() {
		t.Errorf("repository: claims = %+v, err = %v", c, err)
	}
	if c, err := h.Authenticate(r, ""); err != nil || c.Scope != grant.ScopeOperator || c.Repo != "" {
		t.Errorf("no repository: claims = %+v, err = %v, want operator", c, err)
	}
	if _, err := h.Authenticate(r, "other"); !errors.Is(err, grant.ErrGrant) {
		t.Errorf("another repository: err = %v, want grant.ErrGrant", err)
	}
}

func TestUserTokenAnswersOnlyItsRepositories(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_000_000, 0)
	tok, _, hash, _ := usertoken.New()
	v := usertoken.Verifier{Now: func() time.Time { return now }, Token: func(*http.Request) string { return tok },
		Store: store{hash: {Principal: "p", Scope: identity.ScopeRead, Repos: []string{"r"}}}}
	r, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)
	u := access.UserToken{Verifier: v}
	if c, err := u.Authenticate(r, "r"); err != nil || c.Scope != grant.ScopeRead || c.Subject != "p" || c.Exp != now.Add(time.Hour).Unix() {
		t.Errorf("claims = %+v, err = %v", c, err)
	}
	for _, repo := range []string{"", "other"} {
		if _, err := u.Authenticate(r, repo); !errors.Is(err, grant.ErrGrant) {
			t.Errorf("repo %q: err = %v, want grant.ErrGrant", repo, err)
		}
	}
}

func TestNamesGivesTheRepositoriesThatEachCredentialNames(t *testing.T) {
	t.Parallel()
	now := time.Unix(1_000_000, 0)
	r, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)
	h := access.Human{Verifier: fixed{Subject: "a@b.test", Exp: now.Add(time.Hour)}, Rules: identity.Rules{
		{Principals: []string{"a@b.test"}, Repos: []string{"r1", "r2"}, Scope: identity.ScopeRead}}}
	if c, v, err := h.Names(r); err != nil || v.All || !slices.Equal(v.Repos, []string{"r1", "r2"}) || c.Scope != grant.ScopeRead || c.Repo != "" {
		t.Errorf("person: %+v %+v %v", c, v, err)
	}
	admin := access.Human{Verifier: fixed{Subject: "a@b.test", Exp: now.Add(time.Hour)}, Rules: identity.Rules{{Principals: []string{"a@b.test"}, Scope: identity.ScopeAdmin}}}
	if c, v, err := admin.Names(r); err != nil || !v.All || c.Scope != grant.ScopeOperator {
		t.Errorf("admin person: %+v %+v %v", c, v, err)
	}
	if _, _, err := (access.Human{Verifier: fixed{Subject: "x"}, Rules: identity.Rules{}}).Names(r); !errors.Is(err, grant.ErrGrant) {
		t.Errorf("a person with no rule: %v", err)
	}
	tok, _, hash, _ := usertoken.New()
	v := usertoken.Verifier{Now: func() time.Time { return now }, Token: func(*http.Request) string { return tok }, Store: store{hash: {Principal: "p", Scope: identity.ScopeWrite, Repos: []string{"r"}}}}
	if c, vis, err := (access.UserToken{Verifier: v}).Names(r); err != nil || vis.All || !slices.Equal(vis.Repos, []string{"r"}) || c.Scope != grant.ScopeWrite {
		t.Errorf("token: %+v %+v %v", c, vis, err)
	}
	v.Store = store{hash: {Principal: "p", Scope: identity.ScopeAdmin}}
	if c, vis, err := (access.UserToken{Verifier: v}).Names(r); err != nil || !vis.All || c.Scope != grant.ScopeOperator {
		t.Errorf("admin token: %+v %+v %v", c, vis, err)
	}
	chain := access.ChainNamers(nil, access.UserToken{Verifier: v})
	if _, vis, err := chain.Names(r); err != nil || !vis.All {
		t.Errorf("chain: %+v %v", vis, err)
	}
}
