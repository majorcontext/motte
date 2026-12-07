package grantsource_test

import (
	"testing"
	"time"

	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/internal/vfs/grantsource"
	"github.com/majorcontext/motte/internal/vfs/grantsource/grantsourcetest"
)

func TestStaticConformance(t *testing.T) {
	t.Parallel()
	grantsourcetest.Run(t, func(t *testing.T, env grantsourcetest.Env) grantsource.Source {
		tok, err := env.Signer.Mint(grant.Claims{Scope: env.Scope, Repo: env.Repo, Exp: time.Now().Add(grant.ShortLife).Unix()})
		if err != nil {
			t.Fatal(err)
		}
		return grantsource.Static(tok)
	})
}
