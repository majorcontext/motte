package meta

import (
	"context"
	"fmt"
	"time"
)

// HomeGuards are the refs of a home elsewhere that may not move freely, as ref names or prefixes that end in "*". A
// Forward ref moves only to a commit that descends from the last accepted one, and a Fixed ref never moves.
type HomeGuards struct {
	Forward []string `json:"forward"`
	Fixed   []string `json:"fixed"`
}

// HomeRefConflict is a MoveHomeRef that lost: Current is the accepted commit, empty for none.
type HomeRefConflict struct{ Current string }

func (e *HomeRefConflict) Error() string {
	return fmt.Sprintf("meta: the accepted commit of the ref is %q", e.Current)
}

// HomeRefStore keeps what this server accepted of the refs of the repositories whose home is another server. Its
// methods take the repository text, and answer ErrNotFound for a repository with no home elsewhere and ErrRepoDeleted
// for a deleted one. Its writes name the Repo.HomeID that the caller read before it asked the home, and answer
// ErrHomeChanged when that one is over.
type HomeRefStore interface {
	// SetHomeGuards replaces the guards of repo and stores e in the same unit. ErrHomeClosed for a closed repository, and
	// ErrHomeOpening for one with a Repo.Opening.
	SetHomeGuards(ctx context.Context, repo, homeID string, g HomeGuards, e AuditEntry) error
	// HomeRefs returns the accepted commit of each ref of repo that has one, by name. It is empty for an unknown repo.
	HomeRefs(ctx context.Context, repo string) (map[string]string, error)
	// HomeRef returns the accepted commit of ref name of repo, empty for none and for an unknown repo.
	HomeRef(ctx context.Context, repo, name string) (string, error)
	// AddHomeRefs stores the accepted commit of each ref name of commits that has none, and returns how many it stored.
	AddHomeRefs(ctx context.Context, repo, homeID string, commits map[string]string) (int, error)
	// MoveHomeRef makes m.Commit the accepted one of the ref m.Name when the accepted one is m.Old and, for a non-nil
	// m.Under, the guards of the repository are m.Under. A lost move is *HomeRefConflict, whose Current is m.Old when only
	// the guards differ.
	MoveHomeRef(ctx context.Context, m HomeRefMove) error
	// AcceptHomeRef is MoveHomeRef for an operator, and stores e in the same unit. An empty m.Commit accepts that the ref is
	// gone. In a closed repository, a ref with no accepted commit has the one of its last list. An accept there changes no
	// ref: a home elsewhere that opens the repository again asks for it, and the open removes it.
	AcceptHomeRef(ctx context.Context, m HomeRefMove, e AuditEntry) error
	// ReplacedRefs returns at most limit refs that the last OpenHome of repo replaced, by kind and name, after the kind and
	// the name of after. It is empty for an unknown repo.
	ReplacedRefs(ctx context.Context, repo string, after ReplacedRef, limit int) ([]ReplacedRef, error)
	// HomeTips returns the recorded tips of the refs names of repo, or of all its refs when there are no names. It is
	// empty for an unknown repo.
	HomeTips(ctx context.Context, repo string, names ...string) ([]HomeTip, error)
	// AddHomeTips records the Commit and the Generation of each tip that has a greater generation than the recorded one
	// of its name. Such a ref is not gone.
	AddHomeTips(ctx context.Context, repo, homeID string, tips []HomeTip) error
	// EndHomeTips records that the refs of tips are gone, each only while its recorded generation is the one of its tip.
	EndHomeTips(ctx context.Context, repo, homeID string, tips []HomeTip) error
}

// HomeTip is the last tip of a ref that this server saw at the home of a repository. The home orders its tips by
// Generation. GoneAt is zero while the home had the ref at the last look.
type HomeTip struct {
	Name, Commit   string
	Generation     int64
	SeenAt, GoneAt time.Time
}

// ReplacedRef is a ref as it was before the last OpenHome of its repository. At is the time of the open, or for a tip the
// time when this server saw it.
type ReplacedRef struct {
	Kind, Name, Commit string
	At                 time.Time
}

// The kinds of a ReplacedRef: a ref that this server had, a commit that it accepted from the home, which is empty for a ref
// that an operator accepted as gone, and the last tip that it saw there.
const (
	ReplacedStored   = "stored"
	ReplacedAccepted = "accepted"
	ReplacedTip      = "tip"
)

// HomeRefMove moves the accepted commit of one ref.
type HomeRefMove struct {
	Repo, HomeID, Name, Old, Commit string
	Under                           *HomeGuards
}

// HomeGuardsRoute and HomeAcceptRoute are the Routes of the audit entries of a new guard list and of an accepted commit
// of a guarded ref. HomeGuardsReplaced is the Result of the first. HomeRefAccepted starts the Result of the second,
// before the old and the new commit.
const (
	HomeGuardsRoute    = "home-guards"
	HomeGuardsReplaced = "replaced"
	HomeAcceptRoute    = "home-ref-accept"
	HomeRefAccepted    = "accepted"
)

// RepoAudit returns the audit entry of a change that an operator makes to the rules of repo or to its ref name.
func RepoAudit(route, result, repo, name string, a Actor) AuditEntry {
	return AuditEntry{ID: NewAuditID(), Route: route, Repo: repo, Ref: name, Result: result, Actor: a, RequestID: a.RequestID}
}
