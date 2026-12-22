package devicekey_test

import (
	"context"
	"encoding/base64"
	"slices"
	"testing"
	"time"

	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/identity/devicekey"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/signing"
)

type registry []meta.Key

func (r registry) Keys(context.Context) ([]meta.Key, error) { return r, nil }

// A service with its own credential format relies on Resolve alone for the rights of a key, so a scope or a repository
// that the verifier loses or widens here is a right that the service loses or grants.
func TestResolveGivesTheRightsOfTheDelegationWithinTheDeviceEntry(t *testing.T) {
	t.Parallel()
	device, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	agent, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	dk, ak := signing.KeyID("dk_", device.Public()), signing.KeyID("ak_", agent.Public())
	v := &devicekey.Verifier{Keys: registry{{Kid: dk, Principal: "p", Public: device.Public().Raw(), Class: meta.KeyFile, Scopes: []string{"land"}, Repos: []string{"a", "b"}}}}
	delegate := func(scope, repo string) string {
		now := time.Now()
		d, err := grant.MintDelegation(device, grant.Delegation{Kid: dk, AgentKey: base64.StdEncoding.EncodeToString(agent.Public().Raw()), AgentKid: ak,
			Principal: "p", Scopes: []string{scope}, Repos: []string{repo}, Label: "l", Iat: now.Unix(), Exp: now.Add(time.Hour).Unix()})
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	for name, c := range map[string]struct {
		kid, delegation string
		repos           []string
	}{
		"device":                    {dk, "", []string{"a", "b"}},
		"agent":                     {ak, delegate("land", "a"), []string{"a"}},
		"agent with no delegation":  {ak, "", nil},
		"agent beyond the scopes":   {ak, delegate("write", "a"), nil},
		"agent beyond the repos":    {ak, delegate("land", "c"), nil},
		"kid that is not a key kid": {"grant-1", "", nil},
	} {
		got, ok := v.Resolve(t.Context(), c.kid, c.delegation)
		if ok != (c.repos != nil) || !slices.Equal(got.Repos, c.repos) || ok && !slices.Equal(got.Scopes, []string{"land"}) {
			t.Errorf("%s: Resolve = %v %v %t, want land on %v", name, got.Scopes, got.Repos, ok, c.repos)
		}
		if ok && (got.Principal.Subject != "p" || got.Principal.Device != dk || (got.Principal.Agent == ak) != (c.kid == ak)) {
			t.Errorf("%s: principal = %+v", name, got.Principal)
		}
	}
}
