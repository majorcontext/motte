// Package devicekey verifies a grant that a registered device key signed, or that an agent key signed under a
// delegation of a registered device key. The registry is the key table of the meta store, which the verifier holds in
// memory and reloads.
package devicekey

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/signing"
)

const (
	// ReloadEvery is the period of the reload that Run makes.
	ReloadEvery = 5 * time.Second
	// MaxStale is the longest that the verifier serves a copy of the registry after the last reload that succeeded.
	MaxStale = 60 * time.Second
	// UnknownEvery is the least time between two reloads that unknown kids cause.
	UnknownEvery = time.Second
	// NegativeFor is how long a kid that a reload did not find stays unknown without a new reload.
	NegativeFor = 30 * time.Second
	// ReloadTimeout bounds one read of the registry, whatever request or loop asked for it.
	ReloadTimeout = 10 * time.Second
	// DelegationHeader carries the delegation when the grant does not carry it.
	DelegationHeader = "Motte-Delegation"
)

// ErrRefused is the one error of a request that no registered key accepts. It never says why.
var ErrRefused = errors.New("devicekey: credential not accepted")

// Keys is the registry.
type Keys interface {
	Keys(ctx context.Context) ([]meta.Key, error)
}

// Verifier accepts a grant of a registered device key, or of an agent key that a delegation names, and gives the
// person that vouched for the key. Grant and Delegation read the texts from a request and default to RequestGrant and
// RequestDelegation.
type Verifier struct {
	Keys       Keys
	Now        func() time.Time
	Grant      func(*http.Request) string
	Delegation func(*http.Request) string

	snap atomic.Pointer[snapshot]

	reloading sync.Mutex
	mu        sync.Mutex
	// lastUnknown is when a kid that the copy lacks last caused a reload. unknown holds the kids that such a reload did
	// not find, with the end of their refusal.
	lastUnknown time.Time
	unknown     map[string]time.Time
}

type snapshot struct {
	byKid map[string]meta.Key
	at    time.Time
}

func (v *Verifier) now() time.Time {
	if v.Now != nil {
		return v.Now()
	}
	return time.Now()
}

// RequestGrant reads the grant from a Bearer header or from the password of a Basic header. A password holds the
// grant, and may hold a space and a delegation after it.
func RequestGrant(r *http.Request) string {
	g, _, _ := strings.Cut(credential(r), " ")
	return g
}

// RequestDelegation reads the header DelegationHeader, or the text after the first space of the credential.
func RequestDelegation(r *http.Request) string {
	if d := r.Header.Get(DelegationHeader); d != "" {
		return d
	}
	_, d, _ := strings.Cut(credential(r), " ")
	return d
}

func credential(r *http.Request) string {
	if tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok {
		return tok
	}
	if _, pass, ok := r.BasicAuth(); ok {
		return pass
	}
	return ""
}

// Verify returns the person that signed the request.
func (v *Verifier) Verify(r *http.Request) (identity.Principal, error) {
	_, p, err := v.Claims(r)
	return p, err
}

// Claims verifies the grant of r and returns its claims with the principal of the key. The claims lie within the
// delegation, which lies within the entry of the device key. The grant is checked with the rules of the grant package
// against the key of the request, not against a configured key.
func (v *Verifier) Claims(r *http.Request) (grant.Claims, identity.Principal, error) {
	grantFn, delegationFn := v.Grant, v.Delegation
	if grantFn == nil {
		grantFn = RequestGrant
	}
	if delegationFn == nil {
		delegationFn = RequestDelegation
	}
	text := grantFn(r)
	if text == "" {
		return grant.Claims{}, identity.Principal{}, ErrRefused
	}
	var held Resolved
	claims, err := grant.VerifyWith(text, v.now(), func(kid string) (signing.Public, []grant.Scope, bool) {
		var ok bool
		held, ok = v.Resolve(r.Context(), kid, delegationFn(r))
		return held.Public, motteScopes(held.Scopes), ok
	})
	if err != nil || !slices.Contains(held.Scopes, string(claims.Scope)) || !slices.Contains(held.Repos, claims.Repo) {
		return grant.Claims{}, identity.Principal{}, ErrRefused
	}
	p := held.Principal
	p.Exp = time.Unix(claims.Exp, 0)
	return claims, p, nil
}

// Resolved is a key that the registry accepts, with the most that a credential signed by it may ask for. Scopes and
// Repos are those of the delegation for an agent key. Principal has no expiry, because the credential sets it.
type Resolved struct {
	Public        signing.Public
	Principal     identity.Principal
	Scopes, Repos []string
}

// Resolve returns the key of kid: a registered device key, or an agent key that delegation names. It is for a service
// that verifies a credential of its own format. That service checks the signature under its own context, the lifetime,
// and that the scope and the repository of the credential are in Scopes and Repos. False means refused.
func (v *Verifier) Resolve(ctx context.Context, kid, delegation string) (Resolved, bool) {
	switch {
	case strings.HasPrefix(kid, "dk_"):
		k, ok := v.device(ctx, kid)
		if !ok {
			return Resolved{}, false
		}
		pub, err := signing.ParsePublicRaw(k.Public)
		if err != nil || signing.KeyID("dk_", pub) != kid {
			return Resolved{}, false
		}
		return Resolved{Public: pub, Principal: principalOf(k), Scopes: k.Scopes, Repos: k.Repos}, true
	case meta.IsAgentKid(kid):
		d, k, pub, ok := v.delegated(ctx, kid, delegation, v.now())
		if !ok {
			return Resolved{}, false
		}
		p := principalOf(k)
		p.Agent, p.Label = kid, d.Label
		return Resolved{Public: pub, Principal: p, Scopes: d.Scopes, Repos: d.Repos}, true
	}
	return Resolved{}, false
}

func principalOf(k meta.Key) identity.Principal {
	return identity.Principal{Subject: k.Principal, Device: k.Kid, Class: string(k.Class)}
}

// motteScopes keeps the scopes that a key may hold on this service: read and write.
func motteScopes(in []string) []grant.Scope {
	var out []grant.Scope
	for _, s := range in {
		if s == string(grant.ScopeRead) || s == string(grant.ScopeWrite) {
			out = append(out, grant.Scope(s))
		}
	}
	return out
}

// delegated checks the delegation text for the agent kid and returns it with the device key entry and the agent key.
func (v *Verifier) delegated(ctx context.Context, agentKid, text string, now time.Time) (grant.Delegation, meta.Key, signing.Public, bool) {
	none := func() (grant.Delegation, meta.Key, signing.Public, bool) {
		return grant.Delegation{}, meta.Key{}, signing.Public{}, false
	}
	if text == "" {
		return none()
	}
	d, payload, sig, err := grant.ParseDelegation(text)
	if err != nil || d.AgentKid != agentKid {
		return none()
	}
	k, ok := v.device(ctx, d.Kid)
	if !ok {
		return none()
	}
	devicePub, err := signing.ParsePublicRaw(k.Public)
	if err != nil || d.Verify(devicePub, payload, sig, now) != nil || d.Principal != k.Principal {
		return none()
	}
	if !subset(d.Scopes, k.Scopes) || !subset(d.Repos, k.Repos) || v.revoked(agentKid) {
		return none()
	}
	pub, err := d.Agent()
	if err != nil {
		return none()
	}
	return d, k, pub, true
}

func subset(part, whole []string) bool {
	for _, p := range part {
		if !slices.Contains(whole, p) {
			return false
		}
	}
	return true
}

func (v *Verifier) revoked(agentKid string) bool {
	s := v.fresh()
	if s == nil {
		return true
	}
	k, ok := s.byKid[agentKid]
	return ok && !k.RevokedAt.IsZero()
}

// fresh returns the copy of the registry, or nil when none is held or the last good copy is older than MaxStale.
func (v *Verifier) fresh() *snapshot {
	s := v.snap.Load()
	if s == nil || v.now().Sub(s.at) > MaxStale {
		return nil
	}
	return s
}

// device returns the live entry of a device key. A kid that the copy does not hold causes one reload, at most one in
// UnknownEvery, and a kid that a reload did not find is refused for NegativeFor without another.
func (v *Verifier) device(ctx context.Context, kid string) (meta.Key, bool) {
	look := func() (meta.Key, bool) {
		s := v.fresh()
		if s == nil {
			return meta.Key{}, false
		}
		k, ok := s.byKid[kid]
		return k, ok && k.RevokedAt.IsZero() && k.Class != meta.KeyAgent && len(k.Public) > 0
	}
	if s := v.snap.Load(); s != nil {
		if _, held := s.byKid[kid]; held {
			return look()
		}
	}
	now := v.now()
	v.mu.Lock()
	if until, ok := v.unknown[kid]; ok && now.Before(until) {
		v.mu.Unlock()
		return meta.Key{}, false
	}
	if now.Sub(v.lastUnknown) < UnknownEvery && !v.lastUnknown.IsZero() {
		v.mu.Unlock()
		return meta.Key{}, false
	}
	v.lastUnknown = now
	v.mu.Unlock()
	if v.Reload(ctx) != nil {
		return meta.Key{}, false
	}
	k, ok := look()
	if !ok {
		v.mu.Lock()
		if v.unknown == nil {
			v.unknown = map[string]time.Time{}
		}
		for old, until := range v.unknown {
			if !now.Before(until) {
				delete(v.unknown, old)
			}
		}
		if _, held := v.snap.Load().byKid[kid]; !held {
			v.unknown[kid] = now.Add(NegativeFor)
		}
		v.mu.Unlock()
	}
	return k, ok
}

// Class returns the class of the registered device key kid, empty when the registry holds no live key of that kid.
func (v *Verifier) Class(ctx context.Context, kid string) meta.KeyClass {
	k, _ := v.device(ctx, kid)
	return k.Class
}

// Reload replaces the copy of the registry with the registry. A failure keeps the last good copy.
func (v *Verifier) Reload(ctx context.Context) error {
	v.reloading.Lock()
	defer v.reloading.Unlock()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ReloadTimeout)
	defer cancel()
	keys, err := v.Keys.Keys(ctx)
	if err != nil {
		return err
	}
	by := make(map[string]meta.Key, len(keys))
	for _, k := range keys {
		by[k.Kid] = k
	}
	v.snap.Store(&snapshot{byKid: by, at: v.now()})
	return nil
}

// Run loads the registry, then reloads it every ReloadEvery until ctx ends. A failed reload keeps the last good copy,
// which serves for MaxStale.
func (v *Verifier) Run(ctx context.Context) {
	_ = v.Reload(ctx)
	t := time.NewTicker(ReloadEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = v.Reload(ctx)
		}
	}
}

var _ identity.Verifier = (*Verifier)(nil)
