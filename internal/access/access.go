// Package access turns the credential of a request into the claims of a grant.
package access

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity"
	"go.majorcontext.com/motte/identity/devicekey"
	"go.majorcontext.com/motte/identity/usertoken"
)

// Authenticator reads the credential of r and returns the claims that it gives. repo is the repository text that the
// route names, empty for a route with none. A credential that is missing, forged, expired or not allowed for repo
// answers grant.ErrGrant, and one that the server cannot check now answers ErrUnavailable. The claims never hold a scope above what the credential gives.
type Authenticator interface {
	Authenticate(r *http.Request, repo string) (grant.Claims, error)
}

var ErrDenied = fmt.Errorf("%w: the credential gives nothing on the repository", grant.ErrGrant)

// ErrUnavailable means that the server cannot tell now whether the credential is good.
var ErrUnavailable = errors.New("access: the credential cannot be checked now")

type chain []Authenticator

// Chain returns an Authenticator that answers with the first claims that one of auths gives. When none gives
// any, it answers ErrUnavailable if one of them cannot tell, and grant.ErrGrant otherwise.
func Chain(auths ...Authenticator) Authenticator {
	var live chain
	for _, a := range auths {
		if a != nil {
			live = append(live, a)
		}
	}
	return live
}

func (c chain) Authenticate(r *http.Request, repo string) (grant.Claims, error) {
	denied, unavailable := false, error(nil)
	for _, a := range c {
		cl, err := a.Authenticate(r, repo)
		if err == nil {
			return cl, nil
		}
		denied = denied || errors.Is(err, ErrDenied)
		if errors.Is(err, ErrUnavailable) {
			unavailable = err
		}
	}
	if unavailable != nil {
		return grant.Claims{}, unavailable
	}
	if denied {
		return grant.Claims{}, ErrDenied
	}
	return grant.Claims{}, grant.ErrGrant
}

// Human gives the claims of the scope that Rules give the principal of Verifier on the repository.
type Human struct {
	Verifier identity.Verifier
	Rules    identity.Rules
}

func (h Human) Authenticate(r *http.Request, repo string) (grant.Claims, error) {
	p, err := h.Verifier.Verify(r)
	if err != nil {
		return grant.Claims{}, grant.ErrGrant
	}
	scope, ok := h.Rules.Match(p, repo)
	if !ok {
		return grant.Claims{}, ErrDenied
	}
	return humanClaims(scope, repo, p.Subject, p.Exp), nil
}

// UserToken gives the claims of the scope and repositories that the record of a per-user token holds.
type UserToken struct{ Verifier usertoken.Verifier }

func (u UserToken) Authenticate(r *http.Request, repo string) (grant.Claims, error) {
	rec, err := u.lookup(r)
	if err != nil {
		return grant.Claims{}, err
	}
	if (repo == "") != (rec.Scope == identity.ScopeAdmin) || repo != "" && !slices.Contains(rec.Repos, repo) {
		return grant.Claims{}, ErrDenied
	}
	p := u.Verifier.Principal(rec)
	return humanClaims(rec.Scope, repo, p.Subject, p.Exp), nil
}

func (u UserToken) lookup(r *http.Request) (usertoken.Record, error) {
	rec, err := u.Verifier.Lookup(r)
	switch {
	case errors.Is(err, usertoken.ErrUnavailable):
		return usertoken.Record{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	case err != nil:
		return usertoken.Record{}, grant.ErrGrant
	}
	return rec, nil
}

// humanClaims is the claims of a human identity that holds scope on repo. The scope admin becomes operator.
func humanClaims(scope, repo, subject string, exp time.Time) grant.Claims {
	if scope == identity.ScopeAdmin {
		scope = string(grant.ScopeOperator)
	}
	return grant.Claims{Scope: grant.Scope(scope), Repo: repo, Subject: subject, Exp: exp.Unix()}
}

// Key gives the claims of a grant that a registered device key, or an agent key under a delegation, signed. Seen, when
// set, receives the principal of each request that Key accepts.
type Key struct {
	Verifier *devicekey.Verifier
	Seen     func(r *http.Request, p identity.Principal)
}

func (k Key) claims(r *http.Request) (grant.Claims, identity.Principal, error) {
	c, p, err := k.Verifier.Claims(r)
	if err != nil {
		return grant.Claims{}, identity.Principal{}, grant.ErrGrant
	}
	c.Subject = p.Subject
	return c, p, nil
}

// accepted reports the principal to Seen, once Key is the authenticator that answers.
func (k Key) accepted(r *http.Request, p identity.Principal) {
	if k.Seen != nil {
		k.Seen(r, p)
	}
}

func (k Key) Authenticate(r *http.Request, repo string) (grant.Claims, error) {
	c, p, err := k.claims(r)
	if err != nil {
		return grant.Claims{}, err
	}
	if repo == "" || c.Repo != repo {
		return grant.Claims{}, ErrDenied
	}
	k.accepted(r, p)
	return c, nil
}
