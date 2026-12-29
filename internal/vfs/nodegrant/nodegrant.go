// Package nodegrant mints the node grants of the CSI plugin.
package nodegrant

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/vfs/grantsource"
	"go.majorcontext.com/motte/internal/vfs/grantsource/urlsource"
	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/volume"
)

// TTL is the life of a node grant. The store keeps a rotated key for as long.
const TTL = grant.NodeLife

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
func (m *Minter) Key() (string, signing.Signer) { return m.signer.Kid, m.signer.Key }

// LoadAttachVerifier reads the public key that verifies attach and rebind grants: JSON {"kid","key"}, where key is the standard
// base64 of a raw ML-DSA-65 public key. The verifier accepts these two scopes from it and no other.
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
	return grant.NewVerifier(grant.Key{Kid: k.Kid, Public: pub, Scopes: []grant.Scope{grant.ScopeAttach, grant.ScopeRebind}}), nil
}

// Mint returns a node grant for the workspace, epoch and repository of pub. It fails when the claims are incomplete.
func (m *Minter) Mint(pub volume.Publication) (string, error) {
	return m.signer.Mint(grant.Claims{Scope: grant.ScopeNode, WS: pub.Workspace, Epoch: pub.Epoch, Repo: pub.Repo, Exp: m.now().Add(TTL).Unix()})
}

// Node returns a fresh node grant of the workspace for each call, so a mount outlives one grant.
func (m *Minter) Node(repo, workspace string, epoch uint64) client.GrantFunc {
	pub := volume.Publication{Workspace: workspace, Epoch: epoch, Repo: repo}
	return func(context.Context) (string, error) { return m.Mint(pub) }
}

// Operator returns a fresh operator grant for each call.
func (m *Minter) Operator() client.GrantFunc {
	return func(context.Context) (string, error) {
		return m.signer.Mint(grant.Claims{Scope: grant.ScopeOperator, Exp: m.now().Add(grant.ShortLife).Unix()})
	}
}

func (m *Minter) Source(scope grant.Scope, repo string) KeySource {
	return KeySource{m: m, scope: scope, repo: repo}
}

type KeySource struct {
	m     *Minter
	scope grant.Scope
	repo  string
}

var _ grantsource.Source = KeySource{}

func (k KeySource) Grant(context.Context) (string, error) {
	return k.m.signer.Mint(grant.Claims{Scope: k.scope, Repo: k.repo, Exp: k.m.now().Add(grant.ShortLife).Unix()})
}

func Resolve(keyFile string, scope grant.Scope, repo string, getenv func(string) string) (client.GrantFunc, error) {
	if keyFile != "" {
		if repo == "" {
			return nil, errors.New("-repo is required with a grant key file")
		}
		m, err := Load(keyFile)
		if err != nil {
			return nil, err
		}
		return m.Source(scope, repo).Grant, nil
	}
	u, err := urlsource.FromEnv(getenv("MOTTE_VFS_GRANT_URL"), getenv("MOTTE_VFS_GRANT_BEARER"), getenv("MOTTE_VFS_GRANT_BEARER_FILE"))
	if err != nil {
		return nil, err
	}
	if u != nil {
		return u.Grant, nil
	}
	if static := getenv(volume.GrantEnv); static != "" {
		return client.StaticGrant(static), nil
	}
	return nil, errors.New("a grant key file, MOTTE_VFS_GRANT_URL or MOTTE_VFS_GRANT is required")
}
