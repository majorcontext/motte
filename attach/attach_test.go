package attach_test

import (
	"strings"
	"testing"
	"time"

	"github.com/majorcontext/motte/attach"
	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/signing"
)

func key(t *testing.T) *signing.Private {
	t.Helper()
	k, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func TestARequestVerifiesOnlyWithTheNodeKeyInsideTheWindow(t *testing.T) {
	t.Parallel()
	node, other := key(t), key(t)
	now := time.Unix(10_000, 0)
	req := attach.Request{PodUID: "pod", VolumeID: "vol", Workspace: "w1", Name: "acme/widgets", TS: now.Unix(), Nonce: "n1"}
	body, sig, err := attach.Sign(node, req)
	if err != nil {
		t.Fatal(err)
	}
	got, err := attach.VerifyRequest(node.Public(), body, sig, now)
	if err != nil || got != req {
		t.Fatalf("VerifyRequest = %+v, %v, want %+v", got, err, req)
	}
	tampered := []byte(strings.Replace(string(body), "acme/widgets", "acme/secrets", 1))
	for name, c := range map[string]struct {
		pub  signing.Public
		body []byte
		now  time.Time
	}{
		"another key":     {other.Public(), body, now},
		"a tampered body": {node.Public(), tampered, now},
		"too old":         {node.Public(), body, now.Add(attach.Window + time.Second)},
		"from the future": {node.Public(), body, now.Add(-attach.Window - time.Second)},
	} {
		if _, err := attach.VerifyRequest(c.pub, c.body, sig, c.now); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := attach.VerifyRequest(node.Public(), body, []byte("x"), now); err == nil {
		t.Error("a short signature was accepted")
	}
}

func TestARequestNeedsEveryFieldAndAValidName(t *testing.T) {
	t.Parallel()
	node := key(t)
	now := time.Unix(10_000, 0)
	good := attach.Request{PodUID: "pod", VolumeID: "vol", Workspace: "w1", Name: "acme/widgets", TS: now.Unix(), Nonce: "n1"}
	bad := map[string]attach.Request{}
	for _, f := range []string{"pod", "volume", "workspace", "name", "nonce"} {
		r := good
		switch f {
		case "pod":
			r.PodUID = ""
		case "volume":
			r.VolumeID = ""
		case "workspace":
			r.Workspace = ""
		case "name":
			r.Name = ""
		case "nonce":
			r.Nonce = ""
		}
		bad["no "+f] = r
	}
	for _, n := range []string{"acme", "acme/", "/widgets", "a/b/c", "acme/..", "../widgets", "acme/wid gets", "acme/wid\x00gets", strings.Repeat("a", 101) + "/x"} {
		r := good
		r.Name = n
		bad["name "+n] = r
	}
	for name, r := range bad {
		body, sig, err := attach.Sign(node, r)
		if err == nil {
			_, err = attach.VerifyRequest(node.Public(), body, sig, now)
		}
		if err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestAnAttachGrantIsAcceptedOnlyForItsPodVolumeAndName(t *testing.T) {
	t.Parallel()
	cp, node := key(t), key(t)
	now := time.Unix(10_000, 0)
	v := grant.NewVerifier(
		grant.Key{Kid: "cp", Public: cp.Public(), Scopes: []grant.Scope{grant.ScopeAttach, grant.ScopeOperator}},
		grant.Key{Kid: "node", Public: node.Public(), Scopes: []grant.Scope{grant.ScopeNode}},
	)
	claims := grant.Claims{Scope: grant.ScopeAttach, WS: "w1", Epoch: 1, Repo: "n:a", Commit: strings.Repeat("a", 40), PodUID: "pod", VolumeID: "vol", Name: "acme/widgets", Exp: now.Add(attach.GrantLife).Unix()}
	mint := func(kid string, k *signing.Private, c grant.Claims) string {
		tok, err := grant.Signer{Kid: kid, Key: k}.Mint(c)
		if err != nil {
			t.Fatal(err)
		}
		return tok
	}
	want := attach.Binding{PodUID: "pod", VolumeID: "vol", Name: "acme/widgets"}
	tok := mint("cp", cp, claims)
	if got, err := attach.VerifyGrant(v, tok, want, now); err != nil || got.WS != "w1" || got.Commit != claims.Commit {
		t.Fatalf("VerifyGrant = %+v, %v", got, err)
	}
	other := claims
	other.PodUID = "pod2"
	otherVol := claims
	otherVol.VolumeID = "vol2"
	otherName := claims
	otherName.Name = "acme/secrets"
	long := claims
	long.Exp = now.Add(attach.GrantLife + time.Minute).Unix()
	for name, c := range map[string]struct {
		token string
		want  attach.Binding
		now   time.Time
	}{
		"another pod":           {mint("cp", cp, other), want, now},
		"another volume":        {mint("cp", cp, otherVol), want, now},
		"another name":          {mint("cp", cp, otherName), want, now},
		"asked for another pod": {tok, attach.Binding{PodUID: "pod2", VolumeID: "vol", Name: "acme/widgets"}, now},
		"expired":               {tok, want, now.Add(attach.GrantLife)},
		"too long a life":       {mint("cp", cp, long), want, now},
		"a node grant":          {mint("node", node, grant.Claims{Scope: grant.ScopeNode, WS: "w1", Epoch: 1, Repo: "n:a"}), want, now},
		"an operator grant":     {mint("cp", cp, grant.Claims{Scope: grant.ScopeOperator, Exp: now.Add(time.Minute).Unix()}), want, now},
		"not a grant":           {"x", want, now},
	} {
		if _, err := attach.VerifyGrant(v, c.token, c.want, c.now); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestARequestBodyWithAnythingAfterTheObjectIsRefused(t *testing.T) {
	t.Parallel()
	node := key(t)
	now := time.Unix(10_000, 0)
	good, _, err := attach.Sign(node, attach.Request{PodUID: "pod", VolumeID: "vol", Workspace: "w1", Name: "acme/widgets", TS: now.Unix(), Nonce: "n1"})
	if err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string][]byte{
		"a second object": append(append([]byte{}, good...), good...),
		"garbage":         append(append([]byte{}, good...), "xyz"...),
	} {
		sig, err := node.Sign(attach.RequestContext, body)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := attach.VerifyRequest(node.Public(), body, sig, now); err == nil {
			t.Errorf("%s: a signed body was accepted", name)
		}
	}
}
