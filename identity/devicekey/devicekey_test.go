package devicekey_test

import (
	"context"
	"encoding/base64"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity/devicekey"
	"go.majorcontext.com/motte/identity/identitytest"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/signing"
)

type registry func(context.Context) ([]meta.Key, error)

func (r registry) Keys(ctx context.Context) ([]meta.Key, error) { return r(ctx) }

func newKey(t *testing.T) *signing.Private {
	t.Helper()
	k, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func entry(k *signing.Private) meta.Key {
	return meta.Key{Kid: signing.KeyID("dk_", k.Public()), Principal: "p", Public: k.Public().Raw(), Class: meta.KeyFile, Scopes: []string{"read", "land"}, Repos: []string{"a", "b"}}
}

func request(t *testing.T, k *signing.Private, exp time.Time) *http.Request {
	t.Helper()
	tok, err := grant.Signer{Kid: signing.KeyID("dk_", k.Public()), Key: k}.Mint(grant.Claims{Scope: grant.ScopeRead, Repo: "a", Exp: exp.Unix()})
	if err != nil {
		t.Fatal(err)
	}
	r, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)
	r.Header.Set("Authorization", "Bearer "+tok)
	return r
}

func TestVerifierConformance(t *testing.T) {
	t.Parallel()
	identitytest.Run(t, func(t *testing.T) identitytest.Fixture {
		live, gone, stranger := newKey(t), newKey(t), newKey(t)
		revoked := entry(gone)
		revoked.RevokedAt = time.Now()
		v := &devicekey.Verifier{Keys: registry(func(context.Context) ([]meta.Key, error) { return []meta.Key{entry(live), revoked}, nil })}
		ask := func(k *signing.Private, in time.Duration) func() *http.Request {
			return func() *http.Request { return request(t, k, time.Now().Add(in)) }
		}
		return identitytest.Fixture{Verifier: v, Subject: "p", Valid: ask(live, time.Minute), Expired: ask(live, -time.Second),
			Forged: ask(stranger, time.Minute), Revoked: ask(gone, time.Minute)}
	})
}

func TestAGrantThatEndsDuringTheReadOfTheRegistryIsRefused(t *testing.T) {
	t.Parallel()
	key := newKey(t)
	synctest.Test(t, func(t *testing.T) {
		v := &devicekey.Verifier{Keys: registry(func(context.Context) ([]meta.Key, error) {
			time.Sleep(5 * time.Second)
			return []meta.Key{entry(key)}, nil
		})}
		if _, err := v.Verify(request(t, key, time.Now().Add(2*time.Second))); err == nil {
			t.Error("a grant was accepted 3 s after its end")
		}
	})
}

func TestABlockedRegistryHoldsNoCallerAndOneReadAtATime(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		v := &devicekey.Verifier{Keys: registry(func(ctx context.Context) ([]meta.Key, error) {
			calls.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		})}
		run, stop := context.WithCancel(t.Context())
		go v.Run(run)
		synctest.Wait()
		for range 20 {
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			if err := v.Reload(ctx); err != context.DeadlineExceeded {
				t.Errorf("a caller whose request ended got %v", err)
			}
			cancel()
		}
		if n := calls.Load(); n != 1 {
			t.Errorf("%d reads began while the first one was blocked, want 1", n)
		}
		queued := make(chan error, 1)
		go func() { queued <- v.Reload(t.Context()) }()
		synctest.Wait()
		stop()
		synctest.Wait()
		if err := <-queued; err == nil || v.Reload(t.Context()) == nil || calls.Load() != 1 {
			t.Errorf("after the stop the queued caller got %v and the registry was read %d times, want errors and one read", err, calls.Load())
		}
	})
}

func TestAPanicOfTheRegistryFailsTheReadAlone(t *testing.T) {
	t.Parallel()
	key, down := newKey(t), true
	v := &devicekey.Verifier{Keys: registry(func(context.Context) ([]meta.Key, error) {
		if down {
			panic("broken")
		}
		return []meta.Key{entry(key)}, nil
	})}
	if err := v.Reload(t.Context()); err == nil {
		t.Error("a read that panicked succeeded")
	}
	down = false
	if err := v.Reload(t.Context()); err != nil {
		t.Errorf("the read after a panic: %v", err)
	}
}

// A service with its own credential format relies on Resolve alone for the rights of a key, so a scope or a repository
// that the verifier loses or widens here is a right that the service loses or grants.
func TestResolveGivesTheRightsOfTheDelegationWithinTheDeviceEntry(t *testing.T) {
	t.Parallel()
	device, agent := newKey(t), newKey(t)
	dk, ak := signing.KeyID("dk_", device.Public()), signing.KeyID("ak_", agent.Public())
	v := &devicekey.Verifier{Keys: registry(func(context.Context) ([]meta.Key, error) { return []meta.Key{entry(device)}, nil })}
	delegate := func(scope, repo string) string {
		now := time.Now()
		d, err := grant.MintDelegation(device, grant.Delegation{Kid: dk, AgentKey: base64.StdEncoding.EncodeToString(agent.Public().Raw()), AgentKid: ak,
			Principal: "p", Scopes: []string{scope}, Repos: []string{repo}, Label: "l", Iat: now.Unix(), Exp: now.Add(time.Hour).Unix()})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	for _, c := range []struct {
		name, kid, delegation string
		scopes, repos         []string
	}{
		{"device", dk, "", []string{"read", "land"}, []string{"a", "b"}},
		{"device after a caller changed its result", dk, "", []string{"read", "land"}, []string{"a", "b"}},
		{"agent", ak, delegate("land", "a"), []string{"land"}, []string{"a"}},
		{"agent with no delegation", ak, "", nil, nil},
		{"agent beyond the scopes", ak, delegate("write", "a"), nil, nil},
		{"agent beyond the repos", ak, delegate("land", "c"), nil, nil},
		{"kid that is not a key kid", "grant-1", "", nil, nil},
	} {
		got, ok := v.Resolve(t.Context(), c.kid, c.delegation)
		if ok != (c.repos != nil) || !slices.Equal(got.Repos, c.repos) || !slices.Equal(got.Scopes, c.scopes) {
			t.Errorf("%s: Resolve = %v %v %t, want %v on %v", c.name, got.Scopes, got.Repos, ok, c.scopes, c.repos)
		}
		if ok && (got.Principal.Subject != "p" || got.Principal.Device != dk || (got.Principal.Agent == ak) != (c.kid == ak)) {
			t.Errorf("%s: principal = %+v", c.name, got.Principal)
		}
		if ok {
			got.Scopes[0], got.Repos[0] = "operator", "x"
		}
	}
}

func TestAPersonWithNoDeviceKeyReadsNoRegistry(t *testing.T) {
	t.Parallel()
	v := &devicekey.Verifier{Keys: registry(func(context.Context) ([]meta.Key, error) {
		t.Error("the registry was read")
		return nil, nil
	})}
	if class := v.Class(t.Context(), ""); class != "" {
		t.Errorf("class = %q, want none", class)
	}
}

func TestTheKeyOfANodeSignsForAPlacementUntilItEnds(t *testing.T) {
	t.Parallel()
	key, device := newKey(t), newKey(t)
	synctest.Test(t, func(t *testing.T) {
		end := time.Now().Add(time.Minute)
		node := meta.Key{Kid: signing.KeyID("nk_", key.Public()), Principal: "n1", Public: key.Public().Raw(), Class: meta.KeyNode, ExpiresAt: end}
		v := &devicekey.Verifier{Keys: registry(func(context.Context) ([]meta.Key, error) { return []meta.Key{node, entry(device)}, nil })}
		ask := func(k *signing.Private, prefix string, change func(*grant.Claims)) *http.Request {
			c := grant.Claims{Scope: grant.ScopeNode, WS: "w1", Epoch: 1, Placement: 1, Repo: "a", Exp: time.Now().Add(time.Hour).Unix()}
			if change != nil {
				change(&c)
			}
			tok, err := grant.Signer{Kid: signing.KeyID(prefix, k.Public()), Key: k}.Mint(c)
			if err != nil {
				t.Fatal(err)
			}
			r, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)
			r.Header.Set("Authorization", "Bearer "+tok)
			return r
		}
		claims, p, err := v.NodeClaims(ask(key, "nk_", nil))
		if err != nil || claims.WS != "w1" || p.Subject != "n1" || p.Device != node.Kid || p.Class != "node" {
			t.Fatalf("claims = %+v of %+v, %v", claims, p, err)
		}
		for name, r := range map[string]*http.Request{
			"without a placement": ask(key, "nk_", func(c *grant.Claims) { c.Placement = 0 }),
			"with another scope":  ask(key, "nk_", func(c *grant.Claims) { *c = grant.Claims{Scope: grant.ScopeRead, Repo: "a", Exp: end.Unix()} }),
			"of a device key":     ask(device, "dk_", nil),
			"of another key":      ask(device, "nk_", nil),
		} {
			if _, _, err := v.NodeClaims(r); err == nil {
				t.Errorf("a grant %s was accepted", name)
			}
		}
		if _, _, err := v.Claims(ask(key, "nk_", nil)); err == nil {
			t.Error("the key of a node was accepted as a device key")
		}
		time.Sleep(time.Until(end))
		if _, _, err := v.NodeClaims(ask(key, "nk_", nil)); err == nil {
			t.Error("a grant of a key that ended was accepted")
		}
	})
}
