package meta

import "context"

// HistoryMark is the history mark of a repository: the store holds every commit that Commit reaches. Commit is empty
// when no mark is recorded. Epoch counts the invalidations of the mark and never decreases.
type HistoryMark struct {
	Commit string
	Epoch  int64
}

// HistoryMarkConflict is a lost SetHistoryMark. Current is the stored mark.
type HistoryMarkConflict struct{ Current HistoryMark }

func (*HistoryMarkConflict) Error() string { return "meta: history mark conflict" }

// HistoryMarkStore keeps the history mark of each repository. See History mark for the contract.
type HistoryMarkStore interface {
	// HistoryMark returns the mark of repo, and the zero mark when none is stored.
	HistoryMark(ctx context.Context, repo string) (HistoryMark, error)
	// SetHistoryMark stores commit as the mark of repo when the stored mark is expect. A lost write is
	// *HistoryMarkConflict, and a deleted repo is ErrRepoDeleted.
	SetHistoryMark(ctx context.Context, repo, commit string, expect HistoryMark) error
	// InvalidateHistoryMarks clears the commit of the mark of repo and raises its epoch by one. A deleted repo is
	// ErrRepoDeleted.
	InvalidateHistoryMarks(ctx context.Context, repo string) error
}
