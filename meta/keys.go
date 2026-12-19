package meta

import (
	"context"
	"strings"
	"time"
)

// KeyClass is the kind of key that signs: "enclave" and "file" are device keys, "agent" is a key that a device
// delegates to.
type KeyClass string

const (
	KeyEnclave KeyClass = "enclave"
	KeyFile    KeyClass = "file"
	KeyAgent   KeyClass = "agent"
)

// AgentKidPrefix starts the kid of an agent key.
const AgentKidPrefix = "ak_"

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

// KeyStore keeps the registry of device and agent keys.
type KeyStore interface {
	// CreateKey stores k. ErrExists when k.Kid exists.
	CreateKey(ctx context.Context, k Key) error
	// Keys lists every key, revoked ones included, oldest first, ties by kid.
	Keys(ctx context.Context) ([]Key, error)
	// RevokeKey sets RevokedAt of kid once. A repeat keeps the first time and is not an error. An unknown kid with
	// the prefix AgentKidPrefix inserts a revoked key of class KeyAgent with no principal and no public key, so a
	// delegation of an agent that the registry never saw can still be refused. Any other unknown kid is ErrNotFound.
	RevokeKey(ctx context.Context, kid string) error
}

// IsAgentKid reports whether kid has the prefix of an agent key.
func IsAgentKid(kid string) bool { return strings.HasPrefix(kid, AgentKidPrefix) }
