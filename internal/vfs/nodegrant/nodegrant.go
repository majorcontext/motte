// Package nodegrant mints the node grants of the CSI plugin.
package nodegrant

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/majorcontext/motte/grant"
	"github.com/majorcontext/motte/signing"
	"github.com/majorcontext/motte/volume"
)

// TTL is the life of a node grant. The store keeps a rotated key for as long.
const TTL = time.Hour

// Minter signs the node grant of a workspace volume.
type Minter struct {
	signer grant.Signer
	now    func() time.Time
}

// Load reads a key file: JSON {"kid","key"}, where key is a PKCS#8 PEM block of an ML-DSA-65 private key.
func Load(path string) (*Minter, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var k struct{ Kid, Key string }
	if err := json.Unmarshal(raw, &k); err != nil || k.Kid == "" {
		return nil, errors.New("grant key file: want JSON with kid and key")
	}
	key, err := signing.ParsePrivate(k.Key)
	if err != nil {
		return nil, fmt.Errorf("grant key file: kid %q: %w", k.Kid, err)
	}
	return &Minter{signer: grant.Signer{Kid: k.Kid, Key: key}, now: time.Now}, nil
}

// Key returns the key id and the private key of the node. The plugin signs the attach requests with them.
func (m *Minter) Key() (string, *signing.Private) { return m.signer.Kid, m.signer.Key }

// LoadAttachVerifier reads the public key that verifies attach grants: JSON {"kid","key"}, where key is the standard
// base64 of a raw ML-DSA-65 public key. The verifier accepts the scope attach from it and no other.
func LoadAttachVerifier(path string) (*grant.Verifier, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var k struct{ Kid, Key string }
	if err := json.Unmarshal(raw, &k); err != nil || k.Kid == "" {
		return nil, errors.New("attach key file: want JSON with kid and key")
	}
	pub, err := signing.ParsePublic(k.Key)
	if err != nil {
		return nil, fmt.Errorf("attach key file: kid %q: %w", k.Kid, err)
	}
	return grant.NewVerifier(grant.Key{Kid: k.Kid, Public: pub, Scopes: []grant.Scope{grant.ScopeAttach}}), nil
}

// Mint returns a node grant for the workspace, epoch and repository of pub. It fails when the claims are incomplete.
func (m *Minter) Mint(pub volume.Publication) (string, error) {
	return m.signer.Mint(grant.Claims{Scope: grant.ScopeNode, WS: pub.Workspace, Epoch: pub.Epoch, Repo: pub.Repo, Exp: m.now().Add(TTL).Unix()})
}
