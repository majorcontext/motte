package grant

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/signing"
)

const iat = 1_800_000_000

func delegationFor(device, agent *signing.Private, iat, life int64) Delegation {
	return Delegation{
		Kid: signing.KeyID("dk_", device.Public()), AgentKey: base64.StdEncoding.EncodeToString(agent.Public().Raw()),
		AgentKid: signing.KeyID("ak_", agent.Public()), Principal: "andybons", Scopes: []string{"read", "write", "land"},
		Iat: iat, Exp: iat + life,
	}
}

type delegationCase struct {
	edit  func(*Delegation)
	now   int64
	sign  string
	valid bool
}

func delegationCases(other *signing.Private) map[string]delegationCase {
	keep := func(*Delegation) {}
	return map[string]delegationCase{
		"valid":              {keep, iat + 10, "", true},
		"label-128":          {func(d *Delegation) { d.Label = strings.Repeat("a", 128) }, iat + 10, "", true},
		"iat-ahead-30s":      {keep, iat - 30, "", true},
		"iat-ahead-31s":      {keep, iat - 31, "", false},
		"expired":            {keep, iat + 3600, "", false},
		"life-over-12h":      {func(d *Delegation) { d.Exp = iat + 12*3600 + 1 }, iat + 10, "", false},
		"overflow":           {func(d *Delegation) { d.Iat, d.Exp = -1, 1<<63-1 }, iat + 10, "", false},
		"label-129":          {func(d *Delegation) { d.Label = strings.Repeat("a", 129) }, iat + 10, "", false},
		"label-two-lines":    {func(d *Delegation) { d.Label = "a\nb" }, iat + 10, "", false},
		"no-principal":       {func(d *Delegation) { d.Principal = "" }, iat + 10, "", false},
		"no-scope":           {func(d *Delegation) { d.Scopes = nil }, iat + 10, "", false},
		"scope-outside-set":  {func(d *Delegation) { d.Scopes = []string{"merge"} }, iat + 10, "", false},
		"scope-duplicate":    {func(d *Delegation) { d.Scopes = []string{"read", "read"} }, iat + 10, "", false},
		"agent-kid-mismatch": {func(d *Delegation) { d.AgentKid = "ak_" + strings.Repeat("0", 32) }, iat + 10, "", false},
		"kid-not-device":     {func(d *Delegation) { d.Kid = signing.KeyID("dk_", other.Public()) }, iat + 10, "", false},
		"tampered-signature": {keep, iat + 10, "tamper", false},
		"wrong-context":      {keep, iat + 10, Context, false},
	}
}

func (c delegationCase) token(t *testing.T, device, agent *signing.Private) string {
	t.Helper()
	d := delegationFor(device, agent, iat, 3600)
	c.edit(&d)
	if tok, err := MintDelegation(device, d); c.sign == "" && err == nil {
		return tok
	} else if c.valid {
		t.Fatal(err)
	}
	payload := base64.RawURLEncoding.EncodeToString(must(json.Marshal(d)))
	sig := must(device.Sign(DelegationContext, []byte(payload)))
	if c.sign == "tamper" {
		sig[0] ^= 1
	} else if c.sign != "" {
		sig = must(device.Sign(c.sign, []byte(payload)))
	}
	return DelegationPrefix + payload + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func verdict(t *testing.T, tok string, pub signing.Public, now int64) bool {
	t.Helper()
	d, payload, sig, err := ParseDelegation(tok)
	if err != nil {
		t.Fatal(err)
	}
	_, aerr := d.Agent()
	return aerr == nil && d.Verify(pub, payload, sig, time.Unix(now, 0)) == nil
}

func TestDelegationCases(t *testing.T) {
	t.Parallel()
	device, agent := mlKey(t), mlKey(t)
	for name, c := range delegationCases(mlKey(t)) {
		if got := verdict(t, c.token(t, device, agent), device.Public(), c.now); got != c.valid {
			t.Errorf("%s: valid = %v, want %v", name, got, c.valid)
		}
	}
}

func TestParseDelegationRefusals(t *testing.T) {
	t.Parallel()
	tok := delegationCases(nil)["valid"].token(t, mlKey(t), mlKey(t))
	payload, sig, _ := strings.Cut(strings.TrimPrefix(tok, DelegationPrefix), ".")
	body := must(base64.RawURLEncoding.DecodeString(payload))
	for len(body)%3 != 1 {
		body = append(body, ' ')
	}
	loose := base64.RawURLEncoding.EncodeToString(body)
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	loose = loose[:len(loose)-1] + string(alphabet[strings.IndexByte(alphabet, loose[len(loose)-1])^1])
	fields := func(extra string) string {
		body := must(base64.RawURLEncoding.DecodeString(payload))
		return DelegationPrefix + base64.RawURLEncoding.EncodeToString(append(body[:len(body)-1], extra...)) + "." + sig
	}
	for name, bad := range map[string]string{
		"unknown field": fields(`,"refs":["refs/heads/agent/*"]}`),
		"second value":  fields("}{}"),
		"no prefix":     payload + "." + sig,
		"newline":       tok + "\n",
		"inner CR":      DelegationPrefix + payload + "\r." + sig,
		"trailing bits": DelegationPrefix + loose + "." + sig,
	} {
		if _, _, _, err := ParseDelegation(bad); err == nil {
			t.Errorf("%s: parsed", name)
		}
	}
}

func TestOnBehalfOnlyOnMerge(t *testing.T) {
	t.Parallel()
	s := Signer{Kid: "ak", Key: mlKey(t)}
	mint := func(c Claims) bool { _, err := s.Mint(c); return err == nil }
	ob := &OnBehalf{Principal: "p", Device: "dk_x", Agent: "ak_x"}
	merge := Claims{Scope: ScopeMerge, Repo: "n:a", Refs: []string{"main"}, OnBehalf: ob, Exp: 1}
	write := Claims{Scope: ScopeWrite, Repo: "n:a", OnBehalf: ob, Exp: 1}
	bad := merge
	bad.OnBehalf = &OnBehalf{Device: "d", Agent: "a"}
	if !mint(merge) || mint(write) || mint(bad) {
		t.Error("on_behalf must be valid on merge with a principal and refused elsewhere")
	}
	for want, o := range map[bool]*OnBehalf{true: {Principal: "p", Device: "dk_x"}, false: {Principal: "p", Agent: "ak_x"}} {
		if merge.OnBehalf = o; mint(merge) != want {
			t.Errorf("on_behalf %+v: minted = %t, want %t", *o, !want, want)
		}
	}
	if merge.OnBehalf = (&OnBehalf{Principal: "p"}); !mint(merge) {
		t.Error("on_behalf of a person with no device key was refused")
	}
}

func TestDelegationHeaderSize(t *testing.T) {
	t.Parallel()
	device, agent := mlKey(t), mlKey(t)
	d := delegationFor(device, agent, 1000, 3600)
	d.Label = strings.Repeat("l", MaxLabelBytes)
	largest := ""
	for n := MaxDelegationBytes; largest == ""; n -= 16 {
		d.Repos = []string{strings.Repeat("r", n)}
		largest, _ = MintDelegation(device, d)
	}
	g, err := Signer{Kid: d.AgentKid, Key: agent}.Mint(Claims{Scope: ScopeWrite, Repo: "native:" + strings.Repeat("r", 256), Exp: 1060})
	if err != nil {
		t.Fatal(err)
	}
	text := g + " " + largest
	if basic := base64.StdEncoding.EncodedLen(len("motte:" + text)); len(text) > 16<<10 || basic > 24<<10 {
		t.Fatalf("the largest delegation with a write grant is %d bytes, and %d as HTTP Basic", len(text), basic)
	}
}

type delegationFixture struct {
	Payload   string `json:"payload"`
	PublicKey string `json:"public_key"`
	Signature string `json:"signature"`
	Now       int64  `json:"now"`
	Valid     bool   `json:"valid"`
}

func TestDelegationFixtures(t *testing.T) {
	t.Parallel()
	dir := filepath.Join("testdata", "delegation")
	if os.Getenv("MOTTE_UPDATE_FIXTURES") == "1" {
		device, agent := mlKey(t), mlKey(t)
		pub := base64.StdEncoding.EncodeToString(device.Public().Raw())
		for name, c := range delegationCases(mlKey(t)) {
			payload, sig, _ := strings.Cut(strings.TrimPrefix(c.token(t, device, agent), DelegationPrefix), ".")
			out := append(must(json.MarshalIndent(delegationFixture{payload, pub, sig, c.now, c.valid}, "", "  ")), '\n')
			if err := os.WriteFile(filepath.Join(dir, name+".json"), out, 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
	files := must(filepath.Glob(filepath.Join(dir, "*.json")))
	if len(files) != len(delegationCases(nil)) {
		t.Fatalf("%d fixtures in %s", len(files), dir)
	}
	for _, f := range files {
		var fx delegationFixture
		if err := json.Unmarshal(must(os.ReadFile(f)), &fx); err != nil {
			t.Fatal(err)
		}
		pub := must(signing.ParsePublicRaw(must(base64.StdEncoding.DecodeString(fx.PublicKey))))
		if got := verdict(t, DelegationPrefix+fx.Payload+"."+fx.Signature, pub, fx.Now); got != fx.Valid {
			t.Errorf("%s: valid = %v, want %v", filepath.Base(f), got, fx.Valid)
		}
	}
}
