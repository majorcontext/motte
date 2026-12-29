package grant

import (
	"crypto/ed25519"
	"encoding/base64"
	"math"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/signing"
)

func mlKey(t *testing.T) *signing.Private {
	t.Helper()
	k, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func must[T any](b T, err error) T {
	if err != nil {
		panic(err)
	}
	return b
}

func TestVerify(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	privA, privB := mlKey(t), mlKey(t)
	pubA, pubB := privA.Public(), privB.Public()
	all := []Scope{ScopeNode, ScopeRead, ScopeWrite, ScopeImport, ScopeOperator, ScopeMerge, ScopeAttach, ScopeRebind, ScopeBind, ScopeNodeKey}
	v := NewVerifier(
		Key{Kid: "cp", Public: pubA, Scopes: all},
		Key{Kid: "node", Public: pubB, Scopes: []Scope{ScopeNode}},
	)
	node := Claims{Scope: ScopeNode, WS: "w1", Epoch: 2, Repo: "n:a", Exp: 1060}
	cp, nodeKey := Signer{Kid: "cp", Key: privA}, Signer{Kid: "node", Key: privB}
	mint := func(s Signer, c Claims) string {
		tok, err := s.Mint(c)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	forged := mint(nodeKey, node)
	forged = strings.Replace(forged, ".", "x.", 1)
	_, ed, _ := ed25519.GenerateKey(nil)
	edPayload := base64.RawURLEncoding.EncodeToString([]byte(`{"kid":"node","scope":"node","ws":"w1","epoch":2,"repo":"n:a","exp":1060}`))
	edToken := prefix + edPayload + "." + base64.RawURLEncoding.EncodeToString(ed25519.Sign(ed, []byte(edPayload)))
	cases := []struct {
		name  string
		token string
		ok    bool
	}{
		{"node key node scope", mint(nodeKey, node), true},
		{"control key any scope", mint(cp, Claims{Scope: ScopeOperator, Exp: 1060}), true},
		{"control key merge scope", mint(cp, Claims{Scope: ScopeMerge, Repo: "n:a", Refs: []string{"*"}, Exp: 1060}), true},
		{"node key merge scope", mint(nodeKey, Claims{Scope: ScopeMerge, Repo: "n:a", Refs: []string{"*"}, Exp: 1060}), false},
		{"node key import scope", mint(nodeKey, Claims{Scope: ScopeImport, Repo: "n:a", Exp: 1060}), false},
		{"write scope with a repo", mint(cp, Claims{Scope: ScopeWrite, Repo: "n:a", Exp: 1060}), true},
		{"node key write scope", mint(nodeKey, Claims{Scope: ScopeWrite, Repo: "n:a", Exp: 1060}), false},
		{"read grant of 48 hours", mint(cp, Claims{Scope: ScopeRead, Repo: "n:a", Exp: 1000 + 48*3600}), false},
		{"read grant of 90 seconds", mint(cp, Claims{Scope: ScopeRead, Repo: "n:a", Exp: 1090}), true},
		{"read grant of 91 seconds", mint(cp, Claims{Scope: ScopeRead, Repo: "n:a", Exp: 1091}), false},
		{"operator grant of 91 seconds", mint(cp, Claims{Scope: ScopeOperator, Exp: 1091}), false},
		{"import grant of 1 hour, bound off", mint(cp, Claims{Scope: ScopeImport, Repo: "n:a", Exp: 1000 + 3600}), true},
		{"node grant of 1 hour and 30 seconds", mint(nodeKey, Claims{Scope: ScopeNode, WS: "w1", Epoch: 2, Repo: "n:a", Exp: 1000 + 3630}), true},
		{"node grant over 1 hour", mint(nodeKey, Claims{Scope: ScopeNode, WS: "w1", Epoch: 2, Repo: "n:a", Exp: 1000 + 3631}), false},
		{"read grant that expires at the end of time", mint(cp, Claims{Scope: ScopeRead, Repo: "n:a", Exp: math.MaxInt64}), false},
		{"node grant at the largest expiry that wraps", mint(nodeKey, Claims{Scope: ScopeNode, WS: "w1", Epoch: 2, Repo: "n:a", Exp: 1000 + 9223372037}), false},
		{"attach grant of 5 minutes", mint(cp, Claims{Scope: ScopeAttach, WS: "w1", Epoch: 2, Repo: "n:a", Commit: "c", PodUID: "p", VolumeID: "v", Name: "o/n", Exp: 1000 + 300}), true},
		{"attach grant of 5 minutes and 1 second", mint(cp, Claims{Scope: ScopeAttach, WS: "w1", Epoch: 2, Repo: "n:a", Commit: "c", PodUID: "p", VolumeID: "v", Name: "o/n", Exp: 1000 + 301}), false},
		{"rebind grant of 5 minutes", mint(cp, Claims{Scope: ScopeRebind, WS: "w1", Epoch: 2, Repo: "n:a", PodUID: "p", Exp: 1000 + 300}), true},
		{"rebind grant of 5 minutes and 1 second", mint(cp, Claims{Scope: ScopeRebind, WS: "w1", Epoch: 2, Repo: "n:a", PodUID: "p", Exp: 1000 + 301}), false},
		{"bind grant of 30 minutes", mint(cp, Claims{Scope: ScopeBind, WS: "w1", Epoch: 2, Placement: 1, Repo: "n:a", Exp: 1000 + 1800}), true},
		{"bind grant over 30 minutes", mint(cp, Claims{Scope: ScopeBind, WS: "w1", Epoch: 2, Placement: 1, Repo: "n:a", Exp: 1000 + 1831}), false},
		{"node key bind scope", mint(nodeKey, Claims{Scope: ScopeBind, WS: "w1", Epoch: 2, Placement: 1, Repo: "n:a", Exp: 1060}), false},
		{"node-key grant over 90 seconds", mint(cp, Claims{Scope: ScopeNodeKey, Exp: 1091}), false},
		{"node key node-key scope", mint(nodeKey, Claims{Scope: ScopeNodeKey, Exp: 1060}), false},
		{"node key rebind scope", mint(nodeKey, Claims{Scope: ScopeRebind, WS: "w1", Epoch: 2, Repo: "n:a", PodUID: "p", Exp: 1060}), false},
		{"expired", mint(cp, Claims{Scope: ScopeRead, Repo: "n:a", Exp: 1000}), false},
		{"unknown kid", mint(Signer{Kid: "old", Key: privA}, node), false},
		{"wrong key for kid", mint(Signer{Kid: "cp", Key: privB}, node), false},
		{"tampered payload", forged, false},
		{"not a grant", "vg1.a.b", false},
		{"ed25519 signature under an ML-DSA kid", edToken, false},
	}
	for _, c := range cases {
		got, err := v.Verify(c.token, now)
		if (err == nil) != c.ok {
			t.Errorf("%s: err = %v, want ok = %v", c.name, err, c.ok)
		}
		if c.ok && got.Exp == 0 {
			t.Errorf("%s: empty claims", c.name)
		}
	}
}

func TestMintRejectsIncompleteClaims(t *testing.T) {
	t.Parallel()
	priv := mlKey(t)
	for _, c := range []Claims{{Scope: ScopeNode, Repo: "n:a"}, {Scope: ScopeRead}, {Scope: ScopeWrite}, {Scope: ScopeMerge}, {Scope: ScopeMerge, Repo: "n:a"}, {Scope: "x"},
		{Scope: ScopeRead, Repo: "n:a", Placement: 1}, {Scope: ScopeOperator, Placement: 1},
		{Scope: ScopeNode, WS: "w1", Epoch: 1, Repo: "n:a", Placement: MaxPlacement + 1},
		{Scope: ScopeBind, WS: "w1", Epoch: 1, Repo: "n:a"}, {Scope: ScopeBind, WS: "w1", Placement: 1, Repo: "n:a"},
		{Scope: ScopeRebind, Epoch: 1, Repo: "n:a", PodUID: "p"}, {Scope: ScopeRebind, WS: "w1", Repo: "n:a", PodUID: "p"},
		{Scope: ScopeRebind, WS: "w1", Epoch: 1, PodUID: "p"}, {Scope: ScopeRebind, WS: "w1", Epoch: 1, Repo: "n:a"},
		{Scope: ScopeRebind, WS: "w1", Epoch: 1, Repo: "n:a", PodUID: "p", VolumeID: "v"}} {
		if _, err := (Signer{Kid: "k", Key: priv}).Mint(c); err == nil {
			t.Errorf("Mint(%+v) accepted", c)
		}
	}
}

func TestTheClaimsThatAGrantWithAnAudienceMayHave(t *testing.T) {
	t.Parallel()
	s := Signer{Kid: "k", Key: mlKey(t)}
	who := &OnBehalf{Principal: "p", Label: "l"}
	for _, c := range []struct {
		claims Claims
		ok     bool
	}{
		{Claims{Scope: ScopeRead, Aud: "u"}, true},
		{Claims{Scope: ScopeWrite, Aud: "u", OnBehalf: who}, true},
		{Claims{Scope: ScopeWrite, Aud: "u"}, true},
		{Claims{Scope: ScopeWrite, OnBehalf: who}, false},
		{Claims{Scope: ScopeRead, Aud: "u", OnBehalf: who}, false},
		{Claims{Scope: ScopeWrite, Aud: "u", OnBehalf: &OnBehalf{Principal: "p", Device: "dk_1"}}, false},
		{Claims{Scope: ScopeMerge, Aud: "u", Refs: []string{"main"}, OnBehalf: who}, true},
		{Claims{Scope: ScopeMerge, Aud: "u"}, false},
		{Claims{Scope: ScopeRebind, WS: "w", Epoch: 2, PodUID: "p"}, true},
		{Claims{Scope: ScopeRebind, WS: "w", Epoch: 2, PodUID: "p", Aud: "u"}, false},
		{Claims{Scope: ScopeAttach, WS: "w", Epoch: 2, PodUID: "p", Commit: "c", VolumeID: "v", Name: "o/n"}, true},
		{Claims{Scope: ScopeAttach, WS: "w", Epoch: 2, PodUID: "p", Commit: "c", VolumeID: "v", Name: "o/n", Aud: "u"}, false},
	} {
		c.claims.Repo = "n:a"
		if _, err := s.Mint(c.claims); (err == nil) != c.ok {
			t.Errorf("Mint(%+v) = %v, want ok = %v", c.claims, err, c.ok)
		}
	}
}

func TestAVerifierAcceptsOnlyItsOwnAudience(t *testing.T) {
	t.Parallel()
	key := mlKey(t)
	s, v := Signer{Kid: "k", Key: key}, NewVerifier(Key{"k", key.Public(), []Scope{ScopeRead}})
	for _, own := range []string{"", "u"} {
		for _, aud := range []string{"", "u", "other"} {
			tok, err := s.Mint(Claims{Scope: ScopeRead, Repo: "n:a", Aud: aud, Exp: 1060})
			if err != nil {
				t.Fatal(err)
			}
			c, err := v.At(own).Verify(tok, time.Unix(1000, 0))
			if want := aud == "" || aud == own; (err == nil) != want || c.Aud != "" {
				t.Errorf("a server at %q, a grant for %q: %+v, %v, want ok = %v and no audience in the claims", own, aud, c, err, want)
			}
		}
	}
}

func TestRefsBelongToMergeGrantsAndMustBePatterns(t *testing.T) {
	t.Parallel()
	priv := mlKey(t)
	s, v := Signer{Kid: "k", Key: priv}, NewVerifier(Key{"k", priv.Public(), []Scope{ScopeMerge}})
	for _, c := range []Claims{{Scope: ScopeRead, Repo: "n:a", Refs: []string{"main"}}, {Scope: ScopeMerge, Repo: "n:a", Refs: []string{"a b"}}, {Scope: ScopeMerge, Repo: "n:a", Refs: make([]string, MaxRefs+1)}} {
		if _, err := s.Mint(c); err == nil {
			t.Errorf("Mint(%+v) accepted", c)
		}
	}
	tok, err := s.Mint(Claims{Scope: ScopeMerge, Repo: "n:a", Refs: []string{"main", "feature/*"}, Exp: 1060})
	got, verr := v.Verify(tok, time.Unix(1000, 0))
	if err != nil || verr != nil || !got.MovesRef("main") || !got.MovesRef("feature/x") || got.MovesRef("release/1") || got.MovesRef("mainx") {
		t.Errorf("claims = %+v, %v, %v: want main and feature/* only", got, err, verr)
	}
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"kid":"k","scope":"merge","repo":"n:a","exp":1060}`))
	signed := "mg1." + payload + "." + base64.RawURLEncoding.EncodeToString(must(priv.Sign(Context, []byte(payload))))
	if _, err := v.Verify(signed, time.Unix(1000, 0)); err == nil {
		t.Error("Verify accepted a merge grant with no refs")
	}
}

func TestRotation(t *testing.T) {
	t.Parallel()
	privOld, privNew := mlKey(t), mlKey(t)
	pubOld, pubNew := privOld.Public(), privNew.Public()
	c := Claims{Scope: ScopeOperator, Exp: 1060}
	old, _ := Signer{Kid: "k1", Key: privOld}.Mint(c)
	fresh, _ := Signer{Kid: "k2", Key: privNew}.Mint(c)
	scopes := []Scope{ScopeOperator}
	both := NewVerifier(Key{"k1", pubOld, scopes}, Key{"k2", pubNew, scopes})
	only := NewVerifier(Key{"k2", pubNew, scopes})
	now := time.Unix(1000, 0)
	for _, tok := range []string{old, fresh} {
		if _, err := both.Verify(tok, now); err != nil {
			t.Fatalf("both keys: %v", err)
		}
	}
	if _, err := only.Verify(old, now); err == nil {
		t.Error("old grant accepted after its key was removed")
	}
}

func TestMLDSASignatureBindsItsContextAndSize(t *testing.T) {
	t.Parallel()
	priv := mlKey(t)
	v := NewVerifier(Key{"k", priv.Public(), []Scope{ScopeOperator}})
	payload := base64.RawURLEncoding.EncodeToString([]byte(`{"kid":"k","scope":"operator","exp":1060}`))
	sign := func(ctx string) string {
		return prefix + payload + "." + base64.RawURLEncoding.EncodeToString(must(priv.Sign(ctx, []byte(payload))))
	}
	if _, err := v.Verify(sign(Context), time.Unix(1000, 0)); err != nil {
		t.Errorf("a grant in its context: %v", err)
	}
	if _, err := v.Verify(sign("ward-token-v1"), time.Unix(1000, 0)); err == nil {
		t.Error("a signature of another context was accepted")
	}
	long := Claims{Scope: ScopeMerge, Repo: "n:a", Refs: make([]string, MaxRefs)}
	for i := range long.Refs {
		long.Refs[i] = strings.Repeat("a", 255)
	}
	if _, err := (Signer{Kid: "k", Key: priv}).Mint(long); err != nil {
		t.Errorf("the largest merge grant: %v", err)
	}
	big := base64.RawURLEncoding.EncodeToString([]byte(`{"kid":"k","scope":"operator","exp":1060,"subject":"` + strings.Repeat("a", MaxTokenBytes) + `"}`))
	signed := prefix + big + "." + base64.RawURLEncoding.EncodeToString(must(priv.Sign(Context, []byte(big))))
	if _, err := v.Verify(signed, time.Unix(1000, 0)); err == nil {
		t.Error("a signed grant over the size limit was read")
	}
	if _, err := (Signer{Kid: "k", Key: priv}).Mint(Claims{Scope: ScopeOperator, Subject: strings.Repeat("a", MaxTokenBytes), Exp: 1060}); err == nil {
		t.Error("an oversized grant was minted")
	}
}

func TestAnAttachGrantNamesItsPodVolumeNameAndCommit(t *testing.T) {
	t.Parallel()
	priv := mlKey(t)
	s, v := Signer{Kid: "k", Key: priv}, NewVerifier(Key{"k", priv.Public(), []Scope{ScopeAttach}})
	full := Claims{Scope: ScopeAttach, WS: "w1", Epoch: 1, Repo: "n:a", Commit: strings.Repeat("a", 40), PodUID: "p", VolumeID: "v", Name: "o/n", Exp: 1060}
	tok, err := s.Mint(full)
	if err != nil {
		t.Fatal(err)
	}
	got, err := v.Verify(tok, time.Unix(1000, 0))
	if err != nil || got.PodUID != "p" || got.VolumeID != "v" || got.Name != "o/n" || got.Commit != full.Commit {
		t.Fatalf("claims = %+v, %v", got, err)
	}
	for name, c := range map[string]Claims{
		"no workspace":        {Scope: ScopeAttach, Epoch: 1, Repo: "n:a", Commit: full.Commit, PodUID: "p", VolumeID: "v", Name: "o/n"},
		"no epoch":            {Scope: ScopeAttach, WS: "w1", Repo: "n:a", Commit: full.Commit, PodUID: "p", VolumeID: "v", Name: "o/n"},
		"no repo":             {Scope: ScopeAttach, WS: "w1", Epoch: 1, Commit: full.Commit, PodUID: "p", VolumeID: "v", Name: "o/n"},
		"no commit":           {Scope: ScopeAttach, WS: "w1", Epoch: 1, Repo: "n:a", PodUID: "p", VolumeID: "v", Name: "o/n"},
		"no pod":              {Scope: ScopeAttach, WS: "w1", Epoch: 1, Repo: "n:a", Commit: full.Commit, VolumeID: "v", Name: "o/n"},
		"no volume":           {Scope: ScopeAttach, WS: "w1", Epoch: 1, Repo: "n:a", Commit: full.Commit, PodUID: "p", Name: "o/n"},
		"no name":             {Scope: ScopeAttach, WS: "w1", Epoch: 1, Repo: "n:a", Commit: full.Commit, PodUID: "p", VolumeID: "v"},
		"pod on a node grant": {Scope: ScopeNode, WS: "w1", Epoch: 1, Repo: "n:a", PodUID: "p"},
	} {
		if _, err := s.Mint(c); err == nil {
			t.Errorf("%s: Mint accepted", name)
		}
	}
	other := mlKey(t)
	if _, err := NewVerifier(Key{"k", other.Public(), []Scope{ScopeNode}}).Verify(tok, time.Unix(1000, 0)); err == nil {
		t.Error("a key that may sign node grants only accepted an attach grant")
	}
}

func TestBoundImportLifeRefusesALongImportGrant(t *testing.T) {
	t.Parallel()
	priv := mlKey(t)
	v := NewVerifier(Key{Kid: "cp", Public: priv.Public(), Scopes: []Scope{ScopeImport}}).BoundImportLife()
	now := time.Unix(1000, 0)
	for exp, ok := range map[int64]bool{1090: true, 1091: false, 1000 + 3600: false, math.MaxInt64: false} {
		tok, err := Signer{Kid: "cp", Key: priv}.Mint(Claims{Scope: ScopeImport, Repo: "n:a", Exp: exp})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := v.Verify(tok, now); (err == nil) != ok {
			t.Errorf("exp %d: err = %v, want ok = %v", exp, err, ok)
		}
	}
}
