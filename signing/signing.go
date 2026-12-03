// Package signing holds the signature keys of grants and tokens: Ed25519, which a verifier still accepts while a move is under
// way, and ML-DSA-65.
package signing

import (
	"crypto/ed25519"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"strings"
)

// Alg names a signature algorithm.
type Alg string

const (
	Ed25519 Alg = "ed25519"
	MLDSA65 Alg = "ml-dsa-65"
)

var errKey = errors.New("signing: not a supported key")

// Private signs.
type Private struct {
	ed ed25519.PrivateKey
	ml *mldsa.PrivateKey
}

// Generate makes an ML-DSA-65 key.
func Generate() (*Private, error) {
	k, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		return nil, err
	}
	return &Private{ml: k}, nil
}

// FromEd25519 wraps an Ed25519 key. A key whose public half does not match its seed is unusable: it signs nothing and has no
// public key.
func FromEd25519(k ed25519.PrivateKey) *Private {
	if len(k) != ed25519.PrivateKeySize || !ed25519.NewKeyFromSeed(k.Seed()).Equal(k) {
		return &Private{}
	}
	return &Private{ed: k}
}

// ParsePrivate reads a PKCS#8 PEM block of an Ed25519 or ML-DSA-65 key. Text without a PEM block is the standard base64 of an
// Ed25519 private key or of its 32-byte seed.
func ParsePrivate(text string) (*Private, error) {
	text = strings.TrimSpace(text)
	if strings.HasPrefix(text, "-----BEGIN") {
		block, _ := pem.Decode([]byte(text))
		if block == nil {
			return nil, errKey
		}
		k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
		if err != nil {
			return nil, errKey
		}
		switch k := k.(type) {
		case ed25519.PrivateKey:
			return &Private{ed: k}, nil
		case *mldsa.PrivateKey:
			if k.PublicKey().Parameters() == mldsa.MLDSA65() {
				return &Private{ml: k}, nil
			}
		}
		return nil, errKey
	}
	b, err := base64.StdEncoding.DecodeString(text)
	switch {
	case err != nil:
		return nil, errKey
	case len(b) == ed25519.SeedSize:
		return &Private{ed: ed25519.NewKeyFromSeed(b)}, nil
	case len(b) == ed25519.PrivateKeySize:
		if p := FromEd25519(b); p.usable() {
			return p, nil
		}
	}
	return nil, errKey
}

func (p *Private) usable() bool {
	return p != nil && (p.ml != nil || len(p.ed) == ed25519.PrivateKeySize)
}

// Alg reports the algorithm of the key, or the empty text for an unusable key.
func (p *Private) Alg() Alg {
	switch {
	case !p.usable():
		return ""
	case p.ml != nil:
		return MLDSA65
	}
	return Ed25519
}

// PEM returns the PKCS#8 PEM block of the key.
func (p *Private) PEM() ([]byte, error) {
	if !p.usable() {
		return nil, errKey
	}
	var k any = p.ed
	if p.ml != nil {
		k = p.ml
	}
	der, err := x509.MarshalPKCS8PrivateKey(k)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

// Public returns the public key.
func (p *Private) Public() Public {
	if !p.usable() {
		return Public{}
	}
	if p.ml != nil {
		return Public{ml: p.ml.PublicKey()}
	}
	return Public{ed: p.ed.Public().(ed25519.PublicKey)}
}

// Sign signs msg. An ML-DSA signature binds context, so a signature for one use does not verify for another. An Ed25519
// signature ignores it.
func (p *Private) Sign(context string, msg []byte) ([]byte, error) {
	if !p.usable() {
		return nil, errKey
	}
	if p.ml != nil {
		return p.ml.Sign(rand.Reader, msg, &mldsa.Options{Context: context})
	}
	return ed25519.Sign(p.ed, msg), nil
}

// Public verifies. The zero value verifies nothing.
type Public struct {
	ed ed25519.PublicKey
	ml *mldsa.PublicKey
}

// ParsePublic reads the standard base64 of a raw public key. The length tells the algorithm: 32 bytes is Ed25519 and 1952
// bytes is ML-DSA-65.
func ParsePublic(text string) (Public, error) {
	b, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		return Public{}, errKey
	}
	switch len(b) {
	case ed25519.PublicKeySize:
		return Public{ed: b}, nil
	case mldsa.MLDSA65PublicKeySize:
		k, err := mldsa.NewPublicKey(mldsa.MLDSA65(), b)
		if err != nil {
			return Public{}, errKey
		}
		return Public{ml: k}, nil
	}
	return Public{}, errKey
}

// FromEd25519Public wraps an Ed25519 public key.
func FromEd25519Public(k ed25519.PublicKey) Public { return Public{ed: k} }

// Alg reports the algorithm of the key, or the empty text for the zero value.
func (p Public) Alg() Alg {
	switch {
	case p.ml != nil:
		return MLDSA65
	case p.ed != nil:
		return Ed25519
	}
	return ""
}

// String is the standard base64 of the raw key.
func (p Public) String() string {
	if p.ml != nil {
		return base64.StdEncoding.EncodeToString(p.ml.Bytes())
	}
	return base64.StdEncoding.EncodeToString(p.ed)
}

// Verify reports whether sig is a signature of msg under context.
func (p Public) Verify(context string, msg, sig []byte) bool {
	switch {
	case p.ml != nil:
		return mldsa.Verify(p.ml, msg, sig, &mldsa.Options{Context: context}) == nil
	case len(p.ed) == ed25519.PublicKeySize:
		return ed25519.Verify(p.ed, msg, sig)
	}
	return false
}
