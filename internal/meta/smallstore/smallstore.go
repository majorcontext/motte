package smallstore

import (
	"context"
	"errors"
	"time"
)

const (
	MaxBody  = 256 << 10
	MaxItems = 128
)

var (
	ErrTooLarge = errors.New("meta: small commit exceeds its bounds")
	ErrInvalid  = errors.New("meta: small commit is malformed")
	ErrFull     = errors.New("meta: small commit quota is full")
	ErrRefused  = errors.New("meta: small commit id belongs to another command")
	ErrExpired  = errors.New("meta: small commit decision expired")
)

type Key struct {
	Workspace bool
	Kind, ID  string
}

type Item struct {
	Key
	Offset, Length int
}

type Limits struct {
	WorkspaceBodies, WorkspaceBytes int64
	RepoBodies, RepoBytes           int64
}

type Commit struct {
	Workspace string
	Epoch     uint64
	// Placement is 0 for a commit that holds at every placement of the epoch.
	Placement uint64
	Repo      string
	ID        string
	Digest    string
	Expect    int64
	Heads     []string
	Body      []byte
	Items     []Item
	Limits    Limits
	Now       time.Time
	Expires   time.Time
}

type Receipt struct {
	ID         string
	Digest     string
	Epoch      uint64
	Generation int64
	Heads      []string
	Repeat     bool
}

type Hit struct {
	Key
	Data []byte
}

type View struct {
	Generation int64
	Pending    int64
	Hits       []Hit
}

type Ref struct {
	Workspace  string
	Generation int64
}

type Body struct {
	Ref
	Digest string
	Body   []byte
	Items  []Item
}

type Store interface {
	CommitSmall(ctx context.Context, c Commit) (Receipt, error)
	SmallOutcome(ctx context.Context, ws, id string) (Receipt, error)
	SmallRead(ctx context.Context, repo, ws string, keys []Key) (View, error)
	SmallRepos(ctx context.Context) ([]string, error)
	SmallPending(ctx context.Context, repo string, limit int) ([]Body, error)
	SmallRetire(ctx context.Context, repo string, bodies []Ref) error
	PruneSmallDecisions(ctx context.Context, before time.Time, limit int) (int, error)
}

func (c Commit) Validate() error {
	if len(c.Body) > MaxBody || len(c.Items) > MaxItems {
		return ErrTooLarge
	}
	if c.Workspace == "" || c.ID == "" || c.Digest == "" || c.Epoch == 0 || len(c.Heads) == 0 {
		return ErrInvalid
	}
	seen := make(map[Key]bool, len(c.Items))
	for _, it := range c.Items {
		if it.Kind == "" || it.ID == "" || it.Offset < 0 || it.Length <= 0 || it.Offset > len(c.Body) || it.Length > len(c.Body)-it.Offset || seen[it.Key] {
			return ErrInvalid
		}
		seen[it.Key] = true
	}
	l := c.Limits
	if l.WorkspaceBodies <= 0 || l.WorkspaceBytes <= 0 || l.RepoBodies <= 0 || l.RepoBytes <= 0 {
		return ErrInvalid
	}
	return nil
}

// StoredBody is Body, but never nil: a driver writes a nil slice as NULL, and a commit with no items has no body.
func (c Commit) StoredBody() []byte {
	if c.Body == nil {
		return []byte{}
	}
	return c.Body
}

func (k Key) Scope(repo, ws string) string {
	if k.Workspace {
		return "w:" + ws
	}
	return "r:" + repo
}
