package meta

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"time"
)

// KeyClass is the kind of key that signs: "enclave" and "file" are device keys, "agent" is a key that a device
// delegates to, "server" is the key of another server, "node" is the key of a node.
type KeyClass string

const (
	KeyEnclave KeyClass = "enclave"
	KeyFile    KeyClass = "file"
	KeyAgent   KeyClass = "agent"
	KeyServer  KeyClass = "server"
	KeyNode    KeyClass = "node"
)

// AgentKidPrefix starts the kid of an agent key.
const AgentKidPrefix = "ak_"

// ServerKidPrefix starts the kid of the key of another server.
const ServerKidPrefix = "sk_"

// NodeKidPrefix starts the kid of the key of a node.
const NodeKidPrefix = "nk_"

// MaxNodeKeys is the most live keys of one node.
const MaxNodeKeys = 2

var (
	// ErrKeyRevoked is a PutNodeKey of a key that was revoked, or that belongs to another node.
	ErrKeyRevoked = errors.New("meta: key revoked")
	// ErrNodeKeyLimit is a PutNodeKey for a node that has MaxNodeKeys other live keys.
	ErrNodeKeyLimit = errors.New("meta: node has too many live keys")
)

// Key is the record of a registered public key. CreatedAt is set by the backend. RevokedAt is zero for a key that is
// not revoked. Public is empty for an agent key that RevokeKey recorded before any device registered it.
type Key struct {
	Kid, Principal string
	Public         []byte
	Class          KeyClass
	Scopes, Repos  []string
	CreatedAt      time.Time
	RevokedAt      time.Time
	// ExpiresAt is zero for a key that has no end. A key of class KeyNode always has one, and its Principal is the node.
	ExpiresAt time.Time
}

// KeyStore keeps the registry of device, agent, server and node keys.
type KeyStore interface {
	// CreateKey stores k and, in the same unit, the audit entry KeyAudit of the actor. ErrExists when k.Kid exists, and
	// then no entry is stored.
	CreateKey(ctx context.Context, k Key, actor Actor) error
	// Keys lists every key, revoked ones included, oldest first, ties by kid.
	Keys(ctx context.Context) ([]Key, error)
	// PutNodeKey stores the key k of the node k.Principal, live until k.ExpiresAt, or moves the end of the stored one there
	// and never back. created reports the first, which also stores the audit entry KeyAudit of the actor in the same unit.
	// ErrKeyRevoked and ErrNodeKeyLimit, and then nothing changes. now decides which other keys of the node are live.
	PutNodeKey(ctx context.Context, k Key, now time.Time, actor Actor) (created bool, err error)
	// PruneNodeKeys deletes the keys of nodes that ended before before.
	PruneNodeKeys(ctx context.Context, before time.Time) error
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
