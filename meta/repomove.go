package meta

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrMoving is a write of a ref, a new land or a change of the ref rules while a move of the repository to another
	// home holds them. The hold ends by itself, so the caller sends the write again.
	ErrMoving = errors.New("meta: the repository is moving to another home")
	// ErrMoveDiffers is a move to one home of a repository that already moves to another one.
	ErrMoveDiffers = errors.New("meta: the repository moves to another home")
	// ErrHoldLost is a hold of a move that ended, or that another run has.
	ErrHoldLost = errors.New("meta: the hold of the move is lost")
	// ErrLandsOpen is a switch of a repository with a land that is not done.
	ErrLandsOpen = errors.New("meta: the repository has a land that is not done")
	// ErrRefsMoved is a switch whose refs or rules are not the stored ones.
	ErrRefsMoved = errors.New("meta: the refs of the repository or their rules are not the given ones")
	// ErrStepRuns is a step of a move that another step has.
	ErrStepRuns = errors.New("meta: another step of the move runs, or its time is not over")
	// ErrStepLost is a step whose time is over, or whose move ended.
	ErrStepLost = errors.New("meta: the step does not have the move any more")
	// ErrTooManyRefs is a hold of a repository whose refs do not fit in one switch of the backend.
	ErrTooManyRefs = errors.New("meta: the repository has too many refs for a move")
)

// RepoMove is a move of a repository to the server Home that has not switched yet. HoldUntil is zero for a move that
// holds nothing. StepUntil is the end of the last step that took the move, and zero when that step freed it. Kid is empty,
// or this server is the home of the repository, Home takes it back, and Kid is the key of Home that may close it here.
// ClosedID is empty, or Home has a copy that it closed towards this server, and ClosedID is the Repo.HomeID there.
type RepoMove struct {
	Home, Kid string
	ClosedID  string
	StartedAt time.Time
	HoldUntil time.Time
	StepUntil time.Time
}

// MoveStep is one step of a move: a pass, a switch or an abandon. One step has the move at a time, from TakeMove until it
// frees the move or its end has come. Name is a new one for each step, Now is the clock of the caller, and Until becomes
// the end.
type MoveStep struct {
	Name       string
	Now, Until time.Time
}

// MovedRef is what a move did to one ref at the new home: Commit is the last commit that it surely put there, empty for
// none. While Pending, a write that sets Next, or removes the ref when Next is empty, can have reached the home.
type MovedRef struct {
	Name, Commit string
	Pending      bool
	Next         string
}

// HomeSwitch makes Home the home of Repo. HomeID is the one of Repo before it. Token is the one of the hold. Refs are all refs of Repo as the caller found
// them at Home, Step is the one that did, Rules are the ref rules of Repo that Home has, and Accepted are the commits of the guarded ones.
// ClosedID is RepoMove.ClosedID. With one, the switch stores a HomeOpening, and the Guards wait there for FinishOpen.
type HomeSwitch struct {
	Repo, Home, HomeID, Token string
	ClosedID                  string
	Step                      MoveStep
	Refs                      []Ref
	Rules                     RefRules
	Guards                    HomeGuards
	Accepted                  map[string]string
}

// RepoMoveStore moves a repository from this server to a home elsewhere. Its methods take the repository text. Those
// that change a move answer ErrRepoDeleted for a deleted repository and *HomeElsewhere for one that has another home.
type RepoMoveStore interface {
	// StartMove records a move of repo to home, or returns the one that is there. kid is RepoMove.Kid, and closedID is
	// RepoMove.ClosedID. ErrNotFound, ErrMoveDiffers.
	StartMove(ctx context.Context, repo, home, kid, closedID string) (RepoMove, error)
	// Move returns the move of repo. ErrNotFound when there is none, *HomeElsewhere after the switch.
	Move(ctx context.Context, repo string) (RepoMove, error)
	// HoldMove gives the run token the hold of the move for d, and ends its hold when d is 0. While a hold lasts, every
	// write of a ref but the one of LandRef, a new land and a change of the ref rules is ErrMoving. ErrHoldLost when
	// another run holds, ErrNotFound with no move, ErrTooManyRefs. No write that passed the check before the hold ends
	// after it.
	HoldMove(ctx context.Context, repo, token string, d time.Duration) error
	// MovedRefs returns the refs that the move of repo handled, by name.
	MovedRefs(ctx context.Context, repo string) (map[string]MovedRef, error)
	// TakeMove gives the move of repo to step and returns it. ErrStepRuns, with the move, while another step has it.
	TakeMove(ctx context.Context, repo string, step MoveStep) (RepoMove, error)
	// PutMovedRefs stores refs of the move of repo, over the ones that it has by name, and the end of step, in one unit. A
	// zero Until frees the move. ErrStepLost.
	PutMovedRefs(ctx context.Context, repo string, step MoveStep, refs []MovedRef) error
	// SwitchHome stores the home, the guards and the accepted commits, ends the move and stores e, in one unit. It needs
	// the step, the hold, no land that is not done, that the refs of the repository are w.Refs by name, commit and generation, and that its rules
	// are w.Rules: ErrHomeChanged, ErrStepLost, ErrHoldLost, ErrLandsOpen, ErrRefsMoved, in that order. A move with a Kid has no hold for it. A repository whose home is w.Home already is no error.
	SwitchHome(ctx context.Context, w HomeSwitch, e AuditEntry) error
	// AbandonMove ends the move and its hold, and forgets its refs. ErrStepLost.
	AbandonMove(ctx context.Context, repo string, step MoveStep) error
}

// HomeMoveRoute and HomeMoved are the Route and the start of the Result of the audit entry of a switch, before the name
// of the home.
const (
	HomeMoveRoute = "home-move"
	HomeMoved     = "moved"
)
