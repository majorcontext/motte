package grantsourcetest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/vfs/grantsource"
	"github.com/majorcontext/motte/signing"
)

type Env struct {
	Signer grant.Signer
	Scope  grant.Scope
	Repo   string
}

type Factory func(t *testing.T, env Env) grantsource.Source

func Run(t *testing.T, newSource Factory) {
	t.Helper()
	priv, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	env := Env{Signer: grant.Signer{Kid: "k", Key: priv}, Scope: grant.ScopeRead, Repo: "native:r"}
	verifier := grant.NewVerifier(grant.Key{Kid: "k", Public: priv.Public(), Scopes: []grant.Scope{grant.ScopeRead}})
	check := func(t *testing.T, s grantsource.Source) {
		tok, err := s.Grant(context.Background())
		if err != nil {
			t.Error(err)
			return
		}
		c, err := verifier.Verify(tok, time.Now())
		if err != nil || c.Scope != env.Scope || c.Repo != env.Repo {
			t.Errorf("grant %q: claims %+v err %v, want a valid %s grant of %s", tok, c, err, env.Scope, env.Repo)
		}
	}
	t.Run("answers a grant that verifies for its scope and repository", func(t *testing.T) {
		t.Parallel()
		check(t, newSource(t, env))
	})
	t.Run("answers a valid grant on every call", func(t *testing.T) {
		t.Parallel()
		s := newSource(t, env)
		for range 3 {
			check(t, s)
		}
	})
	t.Run("answers valid grants to concurrent calls", func(t *testing.T) {
		t.Parallel()
		s := newSource(t, env)
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() { check(t, s) })
		}
		wg.Wait()
	})
}
