// Package signing holds the ML-DSA-65 signature keys of grants and tokens.
package signing

import (
	"crypto/mldsa"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"strings"
)

var (
	errPrivate = errors.New("signing: not an ML-DSA-65 private key; make one with `motte keygen`")
	errPublic  = errors.New("signing: not an ML-DSA-65 public key; make one with `motte keygen`")
)

// Signer signs under a context and reports the key that verifies its signatures.
type Signer interface {
	Sign(context string, msg []byte) ([]byte, error)
	Public() Public
}

var _ Signer = (*Private)(nil)

// Private signs.
type Private struct {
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

// ParsePrivate reads a PKCS#8 PEM block of an ML-DSA-65 key. Any other text is refused.
func ParsePrivate(text string) (*Private, error) {
	block, _ := pem.Decode([]byte(strings.TrimSpace(text)))
	if block == nil {
		return nil, errPrivate
	}
	k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, errPrivate
	}
	if k, ok := k.(*mldsa.PrivateKey); ok && k.PublicKey().Parameters() == mldsa.MLDSA65() {
		return &Private{ml: k}, nil
	}
	return nil, errPrivate
}

// PEM returns the PKCS#8 PEM block of the key.
func (p *Private) PEM() ([]byte, error) {
	if p == nil || p.ml == nil {
		return nil, errPrivate
	}
	der, err := x509.MarshalPKCS8PrivateKey(p.ml)
	if err != nil {
		return nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), nil
}

// Public returns the public key, or the zero value for an unusable key.
func (p *Private) Public() Public {
	if p == nil || p.ml == nil {
		return Public{}
	}
	return Public{ml: p.ml.PublicKey()}
}

// Sign signs msg. The signature binds context, so a signature for one use does not verify for another.
func (p *Private) Sign(context string, msg []byte) ([]byte, error) {
	if p == nil || p.ml == nil {
		return nil, errPrivate
	}
	return p.ml.Sign(rand.Reader, msg, &mldsa.Options{Context: context})
}

// Public verifies. The zero value verifies nothing.
type Public struct {
	ml *mldsa.PublicKey
}

// ParsePublic reads the standard base64 of a raw ML-DSA-65 public key of 1952 bytes. Any other key is refused.
func ParsePublic(text string) (Public, error) {
	b, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		return Public{}, errPublic
	}
	return ParsePublicRaw(b)
}

// String is the standard base64 of the raw key, or the empty text for the zero value.
func (p Public) String() string {
	if p.ml == nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(p.ml.Bytes())
}

// Verify reports whether sig is a signature of msg under context.
func (p Public) Verify(context string, msg, sig []byte) bool {
	return p.ml != nil && mldsa.Verify(p.ml, msg, sig, &mldsa.Options{Context: context}) == nil
}

// Raw returns the raw key bytes, or nil for the zero value.
func (p Public) Raw() []byte {
	if p.ml == nil {
		return nil
	}
	return p.ml.Bytes()
}

// ParsePublicRaw reads a raw ML-DSA-65 public key of 1952 bytes. Any other key is refused.
func ParsePublicRaw(b []byte) (Public, error) {
	if len(b) != mldsa.MLDSA65PublicKeySize {
		return Public{}, errPublic
	}
	k, err := mldsa.NewPublicKey(mldsa.MLDSA65(), b)
	if err != nil {
		return Public{}, errPublic
	}
	return Public{ml: k}, nil
}

// KeyID is prefix and the hex of the first 16 bytes of the SHA-256 of the raw public key. The zero value has none: the result is empty.
func KeyID(prefix string, p Public) string {
	if p.ml == nil {
		return ""
	}
	sum := sha256.Sum256(p.Raw())
	return prefix + hex.EncodeToString(sum[:16])
}
