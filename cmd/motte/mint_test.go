package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/signing"
)

func TestOperatorGrantMintsTheScopeThatTheFlagsName(t *testing.T) {
	t.Parallel()
	priv, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	pem, err := priv.PEM()
	if err != nil {
		t.Fatal(err)
	}
	keyFile := filepath.Join(t.TempDir(), "motte.key")
	if err := os.WriteFile(keyFile, pem, 0o600); err != nil {
		t.Fatal(err)
	}
	all := []grant.Scope{grant.ScopeNode, grant.ScopeRead, grant.ScopeImport, grant.ScopeOperator}
	v := grant.NewVerifier(grant.Key{Kid: "local", Public: priv.Public(), Scopes: all})
	cases := []struct {
		name string
		args []string
		want grant.Claims
		code int
	}{
		{"default is operator", nil, grant.Claims{Scope: grant.ScopeOperator}, 0},
		{"read", []string{"--scope", "read", "--repo", "native:r"}, grant.Claims{Scope: grant.ScopeRead, Repo: "native:r"}, 0},
		{"import", []string{"--scope", "import", "--repo", "native:r"}, grant.Claims{Scope: grant.ScopeImport, Repo: "native:r"}, 0},
		{"node", []string{"--scope", "node", "--repo", "native:r", "--ws", "w1", "--epoch", "3"}, grant.Claims{Scope: grant.ScopeNode, Repo: "native:r", WS: "w1", Epoch: 3}, 0},
		{"read without repo", []string{"--scope", "read"}, grant.Claims{}, 2},
		{"node without workspace", []string{"--scope", "node", "--repo", "native:r"}, grant.Claims{}, 2},
		{"operator with repo", []string{"--repo", "native:r"}, grant.Claims{}, 2},
		{"read with a malformed repo", []string{"--scope", "read", "--repo", "garbage"}, grant.Claims{}, 2},
		{"import with an empty path", []string{"--scope", "import", "--repo", "native:"}, grant.Claims{}, 2},
		{"merge is not offered", []string{"--scope", "merge", "--repo", "native:r"}, grant.Claims{}, 2},
	}
	for _, c := range cases {
		var out, errOut bytes.Buffer
		code := runMint(append([]string{"--key", keyFile, "--kid", "local"}, c.args...), &out, &errOut)
		if code != c.code {
			t.Errorf("%s: exit %d (%s), want %d", c.name, code, errOut.String(), c.code)
			continue
		}
		if c.code != 0 {
			continue
		}
		got, err := v.Verify(strings.TrimSpace(out.String()), time.Now())
		if err != nil {
			t.Errorf("%s: the grant does not verify: %v", c.name, err)
			continue
		}
		if got.Scope != c.want.Scope || got.Repo != c.want.Repo || got.WS != c.want.WS || got.Epoch != c.want.Epoch {
			t.Errorf("%s: claims %+v, want %+v", c.name, got, c.want)
		}
	}
}

func TestOperatorGrantLifeDefaultsAndLimits(t *testing.T) {
	t.Parallel()
	priv, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	pem, err := priv.PEM()
	if err != nil {
		t.Fatal(err)
	}
	keyFile := filepath.Join(t.TempDir(), "motte.key")
	if err := os.WriteFile(keyFile, pem, 0o600); err != nil {
		t.Fatal(err)
	}
	all := []grant.Scope{grant.ScopeNode, grant.ScopeRead, grant.ScopeImport, grant.ScopeOperator}
	v := grant.NewVerifier(grant.Key{Kid: "local", Public: priv.Public(), Scopes: all})
	cases := []struct {
		name string
		args []string
		life time.Duration
		code int
	}{
		{"operator default", nil, time.Minute, 0},
		{"read default", []string{"--scope", "read", "--repo", "native:r"}, time.Minute, 0},
		{"import default", []string{"--scope", "import", "--repo", "native:r"}, time.Minute, 0},
		{"node default", []string{"--scope", "node", "--repo", "native:r", "--ws", "w", "--epoch", "1"}, time.Hour, 0},
		{"read 60s", []string{"--scope", "read", "--repo", "native:r", "--ttl", "60s"}, time.Minute, 0},
		{"read 61s", []string{"--scope", "read", "--repo", "native:r", "--ttl", "61s"}, 0, 2},
		{"operator 1h", []string{"--ttl", "1h"}, 0, 2},
		{"import 1h", []string{"--scope", "import", "--repo", "native:r", "--ttl", "1h"}, 0, 2},
		{"node 1h", []string{"--scope", "node", "--repo", "native:r", "--ws", "w", "--epoch", "1", "--ttl", "1h"}, time.Hour, 0},
		{"node 61m", []string{"--scope", "node", "--repo", "native:r", "--ws", "w", "--epoch", "1", "--ttl", "61m"}, 0, 2},
	}
	for _, c := range cases {
		var out, errOut bytes.Buffer
		now := time.Now()
		code := runMint(append([]string{"--key", keyFile, "--kid", "local"}, c.args...), &out, &errOut)
		if code != c.code {
			t.Errorf("%s: exit %d (%s), want %d", c.name, code, errOut.String(), c.code)
			continue
		}
		if c.code != 0 {
			continue
		}
		got, err := v.Verify(strings.TrimSpace(out.String()), now)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if d := time.Unix(got.Exp, 0).Sub(now); d < c.life-2*time.Second || d > c.life+2*time.Second {
			t.Errorf("%s: life %v, want %v", c.name, d, c.life)
		}
	}
}
