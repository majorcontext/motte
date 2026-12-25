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
	// ErrTooManyRefs is a hold of a repository whose refs do not fit in one switch of the backend.
	ErrTooManyRefs = errors.New("meta: the repository has too many refs for a move")
)

// RepoMove is a move of a repository to the server Home that has not switched yet. HoldUntil is zero for a move that
// holds nothing.
type RepoMove struct {
	Home      string
	StartedAt time.Time
	HoldUntil time.Time
}

// HomeSwitch makes Home the home of Repo. Token is the one of the hold. Refs are all refs of Repo as the caller found
// them at Home, Rules are the ref rules of Repo that Home has, and Accepted are the commits of the guarded ones.
type HomeSwitch struct {
	Repo, Home, Token string
	Refs              []Ref
	Rules             RefRules
	Guards            HomeGuards
	Accepted          map[string]string
}

// RepoMoveStore moves a repository from this server to a home elsewhere. Its methods take the repository text. Those
// that change a move answer ErrRepoDeleted for a deleted repository and *HomeElsewhere for one that has another home.
type RepoMoveStore interface {
	// StartMove records a move of repo to home, or returns the one that is there. ErrNotFound, ErrMoveDiffers.
	StartMove(ctx context.Context, repo, home string) (RepoMove, error)
	// HoldMove gives the run token the hold of the move for d, and ends its hold when d is 0. While a hold lasts, every
	// write of a ref but the one of LandRef, a new land and a change of the ref rules is ErrMoving. ErrHoldLost when
	// another run holds, ErrNotFound with no move, ErrTooManyRefs. No write that passed the check before the hold ends
	// after it.
	HoldMove(ctx context.Context, repo, token string, d time.Duration) error
	// SwitchHome stores the home, the guards and the accepted commits, ends the move and stores e, in one unit. It needs
	// the hold, no land that is not done, that the refs of the repository are w.Refs by name, commit and generation, and that its rules are w.Rules:
	// ErrHoldLost, ErrLandsOpen, ErrRefsMoved, in that order. A repository whose home is w.Home already is no error.
	SwitchHome(ctx context.Context, w HomeSwitch, e AuditEntry) error
	// AbandonMove ends the move and its hold. A repository with no move is no error.
	AbandonMove(ctx context.Context, repo string) error
}

// HomeMoveRoute and HomeMoved are the Route and the start of the Result of the audit entry of a switch, before the name
// of the home.
const (
	HomeMoveRoute = "home-move"
	HomeMoved     = "moved"
)
