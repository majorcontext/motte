package meta

import (
	"context"
	"encoding/hex"
	"strings"
	"time"
)

// KeyClass is the kind of key that signs: "enclave" and "file" are device keys, "agent" is a key that a device
// delegates to, "server" is the key of another server.
type KeyClass string

const (
	KeyEnclave KeyClass = "enclave"
	KeyFile    KeyClass = "file"
	KeyAgent   KeyClass = "agent"
	KeyServer  KeyClass = "server"
)

// AgentKidPrefix starts the kid of an agent key.
const AgentKidPrefix = "ak_"

// ServerKidPrefix starts the kid of the key of another server.
const ServerKidPrefix = "sk_"

// Key is the record of a registered public key. CreatedAt is set by the backend. RevokedAt is zero for a key that is
// not revoked. Public is empty for an agent key that RevokeKey recorded before any device registered it.
type Key struct {
	Kid, Principal string
	Public         []byte
	Class          KeyClass
	Scopes, Repos  []string
	CreatedAt      time.Time
	RevokedAt      time.Time
}

// KeyStore keeps the registry of device, agent and server keys.
type KeyStore interface {
	// CreateKey stores k and, in the same unit, the audit entry KeyAudit of the actor. ErrExists when k.Kid exists, and
	// then no entry is stored.
	CreateKey(ctx context.Context, k Key, actor Actor) error
	// Keys lists every key, revoked ones included, oldest first, ties by kid.
	Keys(ctx context.Context) ([]Key, error)
	// SetKeyRepos replaces Repos of the key kid of class KeyServer and, in the same unit, stores the audit entry KeyAudit
	// of the actor. ErrNotFound when no such key exists or it is revoked, and then no entry is stored.
	SetKeyRepos(ctx context.Context, kid string, repos []string, actor Actor) error
	// RevokeKey sets RevokedAt of kid once. A repeat keeps the first time and is not an error. An unknown kid that
	// IsAgentKid accepts inserts a revoked key of class KeyAgent with no principal and no public key, so a
	// delegation of an agent that the registry never saw can still be refused. Any other unknown kid is ErrNotFound. A
	// revoke that succeeds, a repeat included, stores the audit entry KeyAudit of the actor in the same unit, and
	// ErrNotFound stores none.
	RevokeKey(ctx context.Context, kid string, actor Actor) error
}

// IsAgentKid reports whether kid is the kid of an agent key: AgentKidPrefix and 32 lowercase hex characters. RevokeKey
// records an agent that it never saw, so a looser rule would answer a mistyped kid as a revoke.
func IsAgentKid(kid string) bool {
	id, ok := strings.CutPrefix(kid, AgentKidPrefix)
	raw, err := hex.DecodeString(id)
	return ok && err == nil && len(raw) == 16 && id == strings.ToLower(id)
}
