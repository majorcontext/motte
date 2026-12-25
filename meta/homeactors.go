package meta

import (
	"context"
	"crypto/rand"
	"encoding/hex"
)

// HomeActor is who a home knows by a random ID: the creator of workspaces, or one workspace whose claims named none.
type HomeActor struct{ Home, Creator, Workspace string }

// HomeActorStore names the people of this server to the homes of its repositories. A home gets an ID and never the
// person, and two homes get two IDs, so they cannot compare what they see. An ID is never removed: the audit trail of
// the home keeps it.
type HomeActorStore interface {
	// HomeActorID returns the ID that home knows for the creator of workspace, or for the workspace itself when no
	// claim named a creator. The first call stores a random one. ErrNotFound for an unknown workspace.
	HomeActorID(ctx context.Context, home, workspace string) (string, error)
	// HomeActor returns who id is. ErrNotFound.
	HomeActor(ctx context.Context, id string) (HomeActor, error)
}

// NewHomeActorID returns a random ID, "ha_" and 32 hex digits. Its form does not tell a person from a workspace.
func NewHomeActorID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return "ha_" + hex.EncodeToString(b[:])
}
