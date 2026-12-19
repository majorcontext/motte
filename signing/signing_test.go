package signing

import (
	"bytes"
	"crypto/ed25519"
	"crypto/mldsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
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
	msg := []byte("payload")
	pemText, err := ml.PEM()
	if err != nil {
		t.Fatal(err)
	}
	back, err := ParsePrivate(string(pemText))
	if err != nil {
		t.Fatalf("PEM round trip: %v", err)
	}
	pub, err := ParsePublic(ml.Public().String())
	if err != nil {
		t.Fatalf("public round trip: %v", err)
	}
	sig, err := back.Sign("c", msg)
	if err != nil || !pub.Verify("c", msg, sig) || pub.Verify("c", []byte("other"), sig) {
		t.Errorf("a signature must verify for its message only: %v", err)
	}
	sig, _ = ml.Sign("c", msg)
	if ml.Public().Verify("d", msg, sig) || (Public{}).Verify("c", msg, sig) {
		t.Error("a signature verified in another context, or under no key")
	}
}

func TestParseRefusesWhatIsNotAnMLDSA65Key(t *testing.T) {
	t.Parallel()
	_, ed, _ := ed25519.GenerateKey(nil)
	der, _ := x509.MarshalPKCS8PrivateKey(ed)
	edPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
	b64 := base64.StdEncoding.EncodeToString
	for name, in := range map[string]string{"ed25519 pem": edPEM, "ed25519 key": b64(ed), "ed25519 seed": b64(ed.Seed()), "empty": ""} {
		if _, err := ParsePrivate(in); err == nil || err.Error() != "signing: not an ML-DSA-65 private key; make one with `motte keygen`" {
			t.Errorf("%s: ParsePrivate error = %v", name, err)
		}
	}
	for _, n := range []int{0, 32, 1951} {
		if _, err := ParsePublic(b64(make([]byte, n))); err == nil || err.Error() != "signing: not an ML-DSA-65 public key; make one with `motte keygen`" {
			t.Errorf("%d bytes: ParsePublic error = %v", n, err)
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
	if err != nil || string(text) != k.Public().String()+"\n" {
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
	for name, k := range map[string]*Private{"nil": nilKey, "zero": {}} {
		_, signErr := k.Sign("c", []byte("m"))
		_, pemErr := k.PEM()
		if signErr == nil || pemErr == nil || k.Public().String() != "" {
			t.Errorf("%s: signed or exported", name)
		}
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

func TestKeyIDIsThePrefixAndHalfTheHashOfTheRawKey(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		first  byte
		prefix string
		want   string
	}{
		{0, "dk_", "dk_d666806e11cee19a7c989f7445f90dd4"},
		{1, "ak_", "ak_e933697f7a3d671b8c294452465230d4"},
	} {
		seed := make([]byte, 32)
		for i := range seed {
			seed[i] = c.first + byte(i)
		}
		k, err := mldsa.NewPrivateKey(mldsa.MLDSA65(), seed)
		if err != nil {
			t.Fatal(err)
		}
		pub, err := ParsePublicRaw(k.PublicKey().Bytes())
		if err != nil {
			t.Fatal(err)
		}
		if got := KeyID(c.prefix, pub); got != c.want {
			t.Errorf("KeyID(%q) = %q, want %q", c.prefix, got, c.want)
		}
		if !bytes.Equal(pub.Raw(), k.PublicKey().Bytes()) {
			t.Error("Raw changed the key")
		}
	}
	if got := KeyID("dk_", Public{}); got != "" {
		t.Errorf("KeyID of the zero key = %q, want none", got)
	}
	if _, err := ParsePublicRaw(make([]byte, 32)); err == nil {
		t.Error("a short raw key was accepted")
	}
}
