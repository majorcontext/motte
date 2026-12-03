package signing

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestKeysRoundTripAndVerifyOnlyTheirOwnSignatures(t *testing.T) {
	t.Parallel()
	ml, err := Generate()
	if err != nil {
		t.Fatal(err)
	}
	_, edRaw, _ := ed25519.GenerateKey(nil)
	ed := FromEd25519(edRaw)
	msg := []byte("payload")
	for name, k := range map[string]*Private{"ml-dsa-65": ml, "ed25519": ed} {
		pemText, err := k.PEM()
		if err != nil {
			t.Fatal(err)
		}
		back, err := ParsePrivate(string(pemText))
		if err != nil || back.Alg() != k.Alg() {
			t.Fatalf("%s: PEM round trip: %v", name, err)
		}
		pub, err := ParsePublic(k.Public().String())
		if err != nil || pub.Alg() != k.Alg() {
			t.Fatalf("%s: public round trip: %v", name, err)
		}
		sig, err := back.Sign("c", msg)
		if err != nil || !pub.Verify("c", msg, sig) || pub.Verify("c", []byte("other"), sig) {
			t.Errorf("%s: a signature must verify for its message only: %v", name, err)
		}
	}
	sig, _ := ml.Sign("c", msg)
	if ml.Public().Verify("d", msg, sig) || ed.Public().Verify("c", msg, sig) || (Public{}).Verify("c", msg, sig) {
		t.Error("a signature verified in another context, under another algorithm or under no key")
	}
}

func TestParseRefusesWhatItDoesNotKnow(t *testing.T) {
	t.Parallel()
	seed := base64.StdEncoding.EncodeToString(make([]byte, ed25519.SeedSize))
	if k, err := ParsePrivate(seed + "\n"); err != nil || k.Alg() != Ed25519 {
		t.Errorf("legacy seed text: %v", err)
	}
	for _, in := range []string{"", "!", "AAAA", "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----"} {
		if _, err := ParsePrivate(in); err == nil {
			t.Errorf("ParsePrivate(%q) accepted", in)
		}
	}
	for _, n := range []int{0, 31, 33, 1312, 1951, 2592} {
		if _, err := ParsePublic(base64.StdEncoding.EncodeToString(make([]byte, n))); err == nil {
			t.Errorf("ParsePublic of %d bytes accepted", n)
		}
	}
}

func TestWriteNewKeyMakesAPairAndKeepsFiles(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "pub")
	var out bytes.Buffer
	if err := WriteNewKey(&out, path); err != nil {
		t.Fatal(err)
	}
	k, err := ParsePrivate(out.String())
	text, _ := os.ReadFile(path)
	if err != nil || k.Alg() != MLDSA65 || string(text) != k.Public().String()+"\n" {
		t.Errorf("pair: %v, %q", err, text)
	}
	if err := WriteNewKey(&out, path); err == nil {
		t.Error("an existing public key file was replaced")
	}
	if err := WriteNewKey(&out, os.DevNull); err != nil {
		t.Errorf("a device as the public key target: %v", err)
	}
}

func TestAnUnusableKeySignsNothingAndPanicsNowhere(t *testing.T) {
	t.Parallel()
	var nilKey *Private
	bad := FromEd25519(make(ed25519.PrivateKey, ed25519.PrivateKeySize))
	for name, k := range map[string]*Private{"nil": nilKey, "zero": {}, "mismatched": bad} {
		_, signErr := k.Sign("c", []byte("m"))
		_, pemErr := k.PEM()
		if signErr == nil || pemErr == nil || k.Alg() != "" || k.Public().Alg() != "" {
			t.Errorf("%s: signed or exported", name)
		}
	}
	if _, err := ParsePrivate(base64.StdEncoding.EncodeToString(make([]byte, ed25519.PrivateKeySize))); err == nil {
		t.Error("a 64-byte key that does not match its seed parsed")
	}
}

func TestWriteNewKeySendsThePublicKeyToAPipe(t *testing.T) {
	t.Parallel()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := WriteNewKey(&out, fmt.Sprintf("/dev/fd/%d", w.Fd())); err != nil {
		t.Fatal(err)
	}
	w.Close()
	pub, _ := io.ReadAll(r)
	k, err := ParsePrivate(out.String())
	if err != nil || string(pub) != k.Public().String()+"\n" {
		t.Errorf("public key on the pipe %q, private key error %v", pub, err)
	}
	regular, _ := os.Create(filepath.Join(t.TempDir(), "f"))
	defer regular.Close()
	if err := WriteNewKey(&out, fmt.Sprintf("/dev/fd/%d", regular.Fd())); err == nil {
		t.Error("a descriptor of a regular file was written")
	}
}
