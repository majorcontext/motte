package nodekey_test

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"go.majorcontext.com/motte/nodekey"
	"go.majorcontext.com/motte/signing"
)

func TestARequestNamesTheKeyThatSignedIt(t *testing.T) {
	t.Parallel()
	key, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_000_000, 0)
	body, sig, err := nodekey.Sign(key, "node-1.example", now)
	if err != nil {
		t.Fatal(err)
	}
	other, otherSig, err := nodekey.Sign(key, "node-2", now)
	if err != nil {
		t.Fatal(err)
	}
	broken := bytes.Replace(body, []byte(`{"public_key":"`), []byte(`{"public_key":"\n`), 1)
	brokenSig, err := key.Sign(nodekey.Context, broken)
	if err != nil {
		t.Fatal(err)
	}
	twice := bytes.Replace(body, []byte(`"ts"`), []byte(`"Node":"node-2","ts"`), 1)
	twiceSig, err := key.Sign(nodekey.Context, twice)
	if err != nil {
		t.Fatal(err)
	}
	grantSig, err := key.Sign("motte-grant-v1", body)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		body []byte
		sig  string
		at   time.Duration
		ok   bool
	}{
		{"now", body, sig, 0, true},
		{"at the window", body, sig, time.Minute, true},
		{"before the window", body, sig, -time.Minute, true},
		{"after the window", body, sig, time.Minute + time.Second, false},
		{"too early", body, sig, -time.Minute - time.Second, false},
		{"the signature of another body", body, otherSig, 0, false},
		{"another node", bytes.Replace(body, []byte("node-1"), []byte("node-2"), 1), sig, 0, false},
		{"another context", body, base64.RawURLEncoding.EncodeToString(grantSig), 0, false},
		{"two nodes", twice, base64.RawURLEncoding.EncodeToString(twiceSig), 0, false},
		{"a key with a line break", broken, base64.RawURLEncoding.EncodeToString(brokenSig), 0, false},
		{"no signature", other, "", 0, false},
		{"no body", nil, sig, 0, false},
		{"a large body", append(bytes.Clone(body), bytes.Repeat([]byte(" "), nodekey.MaxBody)...), sig, 0, false},
	} {
		k, err := nodekey.VerifyRequest(c.body, c.sig, now.Add(c.at), time.Minute)
		if (err == nil) != c.ok {
			t.Errorf("%s: %v", c.name, err)
		}
		if c.ok && (k.Node != "node-1.example" || k.Kid != signing.KeyID("nk_", key.Public()) || k.Public.String() != key.Public().String()) {
			t.Errorf("%s: key = %+v", c.name, k)
		}
	}
	for name, ok := range map[string]bool{"a": true, "A_1.b-c": true, strings.Repeat("n", 253): true, "": false, strings.Repeat("n", 254): false, "a b": false, "a/b": false, "é": false} {
		if _, _, err := nodekey.Sign(key, name, now); (err == nil) != ok {
			t.Errorf("node %q: %v", name, err)
		}
	}
}
