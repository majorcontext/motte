// Package attachtest is the conformance suite of repos.Attacher. Every implementation runs Run from a top-level test.
package attachtest

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/attach"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/vfs/repos"
	"go.majorcontext.com/motte/signing"
)

// Env is what the suite fixes for the implementation under test: the pod, the volume, the workspace, the key that
// verifies attach grants and the time.
type Env struct {
	PodUID, VolumeID, Workspace string
	Verifier                    *grant.Verifier
	Now                         time.Time
}

// Control scripts the control plane of the implementation under test. A name with no script is not found.
type Control interface {
	Respond(name string, r attach.Response)
	Fail(name string)
}

// Factory returns an Attacher for env and the control that scripts its answers.
type Factory func(t *testing.T, env Env) (repos.Attacher, Control)

const commit = "0123456789abcdef0123456789abcdef01234567"

func Run(t *testing.T, newAttacher Factory) {
	t.Helper()
	cp, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_700_000_000, 0)
	env := Env{PodUID: "pod-1", VolumeID: "vol-1", Workspace: "w1", Now: now,
		Verifier: grant.NewVerifier(grant.Key{Kid: "cp", Public: cp.Public(), Scopes: []grant.Scope{grant.ScopeAttach}})}
	signer := grant.Signer{Kid: "cp", Key: cp}
	mint := func(c grant.Claims) string {
		tok, err := signer.Mint(c)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	claims := func(name string) grant.Claims {
		return grant.Claims{Scope: grant.ScopeAttach, WS: "att-" + strings.ReplaceAll(name, "/", "-"), Epoch: 1, Repo: "n:" + name, Commit: commit,
			PodUID: env.PodUID, VolumeID: env.VolumeID, Name: name, Exp: now.Add(attach.GrantLife).Unix()}
	}
	run := func(name string, f func(t *testing.T, a repos.Attacher, c Control)) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a, c := newAttacher(t, env)
			f(t, a, c)
		})
	}
	run("ready carries the verified claims", func(t *testing.T, a repos.Attacher, c Control) {
		c.Respond("acme/widgets", attach.Response{Status: attach.Ready, Grant: mint(claims("acme/widgets"))})
		got, err := a.Attach(t.Context(), "acme/widgets")
		if err != nil || got.Status != attach.Ready || got.Claims.Repo != "n:acme/widgets" || got.Claims.Commit != commit || got.Claims.Epoch != 1 {
			t.Fatalf("Attach = %+v, %v", got, err)
		}
	})
	run("denied and not found are answers", func(t *testing.T, a repos.Attacher, c Control) {
		c.Respond("acme/secret", attach.Response{Status: attach.Denied})
		c.Respond("acme/gone", attach.Response{Status: attach.NotFound})
		for name, want := range map[string]attach.Status{"acme/secret": attach.Denied, "acme/gone": attach.NotFound, "acme/unscripted": attach.NotFound} {
			if got, err := a.Attach(t.Context(), name); err != nil || got.Status != want || got.Claims.Repo != "" {
				t.Errorf("Attach(%s) = %+v, %v, want status %s", name, got, err, want)
			}
		}
	})
	run("pending carries the retry hint", func(t *testing.T, a repos.Attacher, c Control) {
		c.Respond("acme/big", attach.Response{Status: attach.Pending, RetryAfterMS: 1500})
		if got, err := a.Attach(t.Context(), "acme/big"); err != nil || got.Status != attach.Pending || got.RetryAfter != 1500*time.Millisecond {
			t.Fatalf("Attach = %+v, %v", got, err)
		}
	})
	run("a huge retry hint is bounded", func(t *testing.T, a repos.Attacher, c Control) {
		c.Respond("acme/big", attach.Response{Status: attach.Pending, RetryAfterMS: min(1<<62, math.MaxInt)})
		if got, err := a.Attach(t.Context(), "acme/big"); err != nil || got.Status != attach.Pending || got.RetryAfter <= 0 || got.RetryAfter > time.Hour {
			t.Fatalf("Attach = %+v, %v, want a retry hint from 0 to one hour", got, err)
		}
	})
	run("a failure of the control plane is an error", func(t *testing.T, a repos.Attacher, c Control) {
		c.Fail("acme/down")
		if got, err := a.Attach(t.Context(), "acme/down"); err == nil {
			t.Fatalf("Attach answered %+v", got)
		}
	})
	run("a grant for another pod, volume or name is an error", func(t *testing.T, a repos.Attacher, c Control) {
		for i, mod := range []func(*grant.Claims){
			func(g *grant.Claims) { g.PodUID = "pod-2" },
			func(g *grant.Claims) { g.VolumeID = "vol-2" },
			func(g *grant.Claims) { g.Name = "acme/other" },
			func(g *grant.Claims) { g.Exp = now.Add(-time.Second).Unix() },
		} {
			g := claims("acme/widgets")
			mod(&g)
			name := "acme/widgets" + strings.Repeat("x", i)
			c.Respond(name, attach.Response{Status: attach.Ready, Grant: mint(g)})
			if got, err := a.Attach(t.Context(), name); err == nil {
				t.Errorf("case %d: Attach answered %+v", i, got)
			}
		}
	})
	run("a ready answer with no grant and an unknown status are errors", func(t *testing.T, a repos.Attacher, c Control) {
		c.Respond("acme/nogrant", attach.Response{Status: attach.Ready})
		c.Respond("acme/weird", attach.Response{Status: "maybe"})
		for _, name := range []string{"acme/nogrant", "acme/weird"} {
			if got, err := a.Attach(t.Context(), name); err == nil {
				t.Errorf("Attach(%s) answered %+v", name, got)
			}
		}
	})
	run("a cancelled context ends the call", func(t *testing.T, a repos.Attacher, c Control) {
		c.Respond("acme/widgets", attach.Response{Status: attach.Ready, Grant: mint(claims("acme/widgets"))})
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if got, err := a.Attach(ctx, "acme/widgets"); err == nil {
			t.Fatalf("Attach answered %+v", got)
		}
	})
}
