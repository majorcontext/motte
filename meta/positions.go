package meta

import (
	"context"
	"time"
)

// InlinePositions is the most positions that one unit carries as its own statement. A larger batch is staged first.
const InlinePositions = 4096

// Branch records that a numbered ref was created at a commit that had position N on the numbered ref Ref.
type Branch struct {
	Ref string
	N   int64
}

// Top is the highest position of a ref and its commit. N is 0 when the ref has no row.
type Top struct {
	N   int64
	Sha string
}

// Numbering is the positions that a ref move writes in its own unit. The rows apply only while the top of the ref is
// After, or while it has no row when After is empty. Shas lists the new commits, oldest first. A staged batch sets Stage
// and Count and leaves Shas empty. Branch is set by the creation of a numbered ref.
type Numbering struct {
	After  string
	Shas   []string
	Stage  string
	Count  int64
	Branch *Branch
}

// Empty reports whether n writes nothing.
func (n Numbering) Empty() bool { return len(n.Shas) == 0 && n.Stage == "" && n.Branch == nil }

// Size is the number of positions that n carries.
func (n Numbering) Size() int64 {
	if n.Stage != "" {
		return n.Count
	}
	return int64(len(n.Shas))
}

// PositionStore is the commit positions of the numbered refs. See Backends for the contract.
type PositionStore interface {
	// UpdateRefNumbered is UpdateRef that also writes the positions of num in its unit, with the audit entry of a
	// non-nil actor in the same unit.
	UpdateRefNumbered(ctx context.Context, repo, name, old, new, kind string, num Numbering, actor *Actor) (Ref, error)
	// MergeRefNumbered is MergeRef that also writes the positions of num in its unit, with the audit entry of a
	// non-nil actor in the same unit.
	MergeRefNumbered(ctx context.Context, repo, name string, expect int64, sha, kind string, num Numbering, actor *Actor) (Ref, error)
	// PositionTop returns the highest position of the ref, zero when it has none.
	PositionTop(ctx context.Context, repo, ref string) (Top, error)
	// CommitAt returns the commit at position n, or ErrNotFound.
	CommitAt(ctx context.Context, repo, ref string, n int64) (string, error)
	// PositionOf returns the position of the commit, or ErrNotFound.
	PositionOf(ctx context.Context, repo, ref, sha string) (int64, error)
	// PositionBranch returns the branch record of the ref, or ErrNotFound.
	PositionBranch(ctx context.Context, repo, ref string) (Branch, error)
	// StagePositions stores shas as the staged rows from, from+1 and so on of stage. A stored row stays.
	StagePositions(ctx context.Context, repo, ref, stage string, from int64, shas []string, now time.Time) error
	// AppendPositions appends shas after the top, while owner holds the land lease of the ref and the top is after. It
	// reports whether it appended. ErrLeaseHeld.
	AppendPositions(ctx context.Context, repo, ref, owner string, now time.Time, after string, shas []string) (bool, error)
	// ClearPositions deletes the rows of the ref while owner holds its land lease, the ref is at tip and the commit of
	// its top row is top. It returns false and deletes nothing when the ref or the top moved. ErrLeaseHeld.
	ClearPositions(ctx context.Context, repo, ref, owner string, now time.Time, tip, top string) (bool, error)
	// PruneStagedPositions deletes the staged rows from before the time.
	PruneStagedPositions(ctx context.Context, before time.Time) error
	// ProtectedRepos lists the repos that have a protected ref pattern, in byte order.
	ProtectedRepos(ctx context.Context) ([]string, error)
}
