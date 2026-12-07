package identity

import (
	"fmt"
	"slices"
	"strings"
)

// The scopes that a rule gives.
const (
	ScopeRead  = "read"
	ScopeWrite = "write"
	// ScopeAdmin lets its principal create a repository. It names no repository.
	ScopeAdmin = "admin"
)

// Rule gives Scope on Repos to Principals. A principal is a subject text, or @domain for every verified email of the
// domain.
type Rule struct {
	Principals []string `json:"principals"`
	Repos      []string `json:"repos"`
	Scope      string   `json:"scope"`
}

// Rules is an ordered list of rules.
type Rules []Rule

// ValidScope reports whether a human identity may hold scope on repos: read or write on at least one repository, or
// admin on none.
func ValidScope(scope string, repos []string) bool {
	return scope == ScopeAdmin && len(repos) == 0 || (scope == ScopeRead || scope == ScopeWrite) && len(repos) > 0
}

// Validate checks the rules.
func (rs Rules) Validate() error {
	for i, r := range rs {
		if !ValidScope(r.Scope, r.Repos) || len(r.Principals) == 0 {
			return fmt.Errorf("rule %d needs principals and the scope admin with no repos, or read or write with repos", i)
		}
	}
	return nil
}

// Match returns the highest scope that the rules give p on repo. repo is empty for a call that names no repository,
// and only a rule of scope admin answers it. The subject matches exactly. A verified email matches without case, and
// a @domain principal matches the domain of a verified email.
func (rs Rules) Match(p Principal, repo string) (scope string, ok bool) {
	for _, r := range rs {
		if (repo == "") != (r.Scope == ScopeAdmin) || repo != "" && !slices.Contains(r.Repos, repo) || !r.matches(p) {
			continue
		}
		if !ok || r.Scope == ScopeWrite {
			scope, ok = r.Scope, true
		}
	}
	return scope, ok
}

// Names returns what the rules say that p may reach without naming a repository: whether a rule of scope admin
// matches p, the highest scope of the other rules that match p, and the repositories that those rules name, once each
// and in the order of the rules.
func (rs Rules) Names(p Principal) (admin bool, scope string, repos []string) {
	for _, r := range rs {
		if !r.matches(p) {
			continue
		}
		if r.Scope == ScopeAdmin {
			admin = true
			continue
		}
		if scope == "" || r.Scope == ScopeWrite {
			scope = r.Scope
		}
		for _, name := range r.Repos {
			if !slices.Contains(repos, name) {
				repos = append(repos, name)
			}
		}
	}
	return admin, scope, repos
}

func (r Rule) matches(p Principal) bool {
	email, domain := "", ""
	if i := strings.LastIndex(p.Email, "@"); p.EmailVerified && i >= 0 {
		email, domain = strings.ToLower(p.Email), strings.ToLower(p.Email[i:])
	}
	return slices.ContainsFunc(r.Principals, func(pr string) bool {
		if pr == p.Subject && p.Subject != "" && !strings.HasPrefix(pr, "@") {
			return true
		}
		pr = strings.ToLower(pr)
		return email != "" && (pr == email || pr == domain)
	})
}
