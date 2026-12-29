package access

import (
	"errors"
	"net/http"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity"
)

// Visible is the set of repositories that a credential names: every repository for an operator, otherwise the listed
// ones.
type Visible struct {
	All   bool
	Repos []string
}

// Namer reads the credential of r and returns its claims and the repositories that it names. It answers
// grant.ErrGrant for a credential that is missing, forged, expired or refused, and ErrUnavailable for one that the server cannot check now.
type Namer interface {
	Names(r *http.Request) (grant.Claims, Visible, error)
}

type namers []Namer

// ChainNamers returns a Namer that answers with the first answer that one of ns gives.
func ChainNamers(ns ...Namer) Namer {
	var live namers
	for _, n := range ns {
		if n != nil {
			live = append(live, n)
		}
	}
	return live
}

func (c namers) Names(r *http.Request) (grant.Claims, Visible, error) {
	refused := grant.ErrGrant
	for _, n := range c {
		cl, v, err := n.Names(r)
		if err == nil {
			return cl, v, nil
		}
		if errors.Is(err, ErrUnavailable) {
			refused = err
		}
	}
	return grant.Claims{}, Visible{}, refused
}

func (a Grant) Names(r *http.Request) (grant.Claims, Visible, error) {
	c, err := a.Authenticate(r, "")
	if err != nil {
		return grant.Claims{}, Visible{}, err
	}
	if c.Scope == grant.ScopeOperator {
		return c, Visible{All: true}, nil
	}
	return c, Visible{Repos: []string{c.Repo}}, nil
}

func (h Human) Names(r *http.Request) (grant.Claims, Visible, error) {
	p, err := h.Verifier.Verify(r)
	if err != nil {
		return grant.Claims{}, Visible{}, grant.ErrGrant
	}
	admin, scope, repos := h.Rules.Names(p)
	switch {
	case admin:
		return humanClaims(identity.ScopeAdmin, "", p.Subject, p.Exp), Visible{All: true}, nil
	case scope != "":
		return humanClaims(scope, "", p.Subject, p.Exp), Visible{Repos: repos}, nil
	}
	return grant.Claims{}, Visible{}, grant.ErrGrant
}

func (u UserToken) Names(r *http.Request) (grant.Claims, Visible, error) {
	rec, err := u.lookup(r)
	if err != nil {
		return grant.Claims{}, Visible{}, err
	}
	p := u.Verifier.Principal(rec)
	c := humanClaims(rec.Scope, "", p.Subject, p.Exp)
	if rec.Scope == identity.ScopeAdmin {
		return c, Visible{All: true}, nil
	}
	return c, Visible{Repos: rec.Repos}, nil
}

func (k Key) Names(r *http.Request) (grant.Claims, Visible, error) {
	c, p, err := k.claims(r)
	if err != nil {
		return grant.Claims{}, Visible{}, err
	}
	k.accepted(r, p)
	return c, Visible{Repos: []string{c.Repo}}, nil
}
