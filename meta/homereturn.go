package meta

import (
	"context"
	"crypto/rand"
	"errors"
)

var (
	// ErrHomeHere is a repository whose home is this server where the call needs one that another server took back or has.
	ErrHomeHere = errors.New("meta: the home of the repository is this server")
	// ErrHomeClosed is new guards for a closed repository.
	ErrHomeClosed = errors.New("meta: the repository is closed, because another server took it back")
	// ErrClosedToOther is a repository with a home elsewhere that is not closed towards the key of the call.
	ErrClosedToOther = errors.New("meta: the repository is not closed towards this key")
	// ErrHomeChanged is a call with a Repo.HomeID that is over: the home changed after the caller read it.
	ErrHomeChanged = errors.New("meta: the home of the repository changed since the caller read it")
)

// NewHomeID returns a random Repo.HomeID. Each change of a home stores a new one, so a late call never matches a later time
// with the same home.
func NewHomeID() string { return "hm_" + rand.Text() }

// HomeClose ends the time of this server as the home of Repo. Kid is the verified key of the server that takes it back,
// Token is the one of the hold, and Refs are all refs of Repo, whose commits that server holds with all that they reach.
type HomeClose struct {
	Repo, HomeID, Kid, Token string
	Refs                     []Ref
}

// ClosedHome is what a closed repository holds for ever. Generation is at least each generation that this server gave.
type ClosedHome struct {
	Home       string
	Refs       []Ref
	Rules      RefRules
	Generation int64
}

// HomeOpen makes this server the home of Repo again, in place of Home, which is closed with Refs, Rules and Generation.
// The refs whose names start with Keep are no part of it.
type HomeOpen struct {
	Repo, Home, HomeID, Keep string
	Refs                     []Ref
	Rules                    RefRules
	Generation               int64
}

// HomeReturnStore takes a repository back from its home. The home closes for ever before the other server opens, so no
// two servers take writes at one time. Its methods take the repository text, and answer ErrRepoDeleted and ErrNotFound.
type HomeReturnStore interface {
	// ProvenCommits lists the commits that AddProven stored, in the order of their names.
	ProvenCommits(ctx context.Context, repo string) ([]string, error)
	// AddProven stores commits that this server holds with all that they reach. A stored one stays, because no object of a
	// repository goes before the repository. ErrNotFound for a repository with no home elsewhere.
	AddProven(ctx context.Context, repo string, commits []string) error
	// CloseHome makes the server of the move the home of the repository, ends the move and stores e, in one unit. It needs
	// a move with c.Kid, the hold, no land that is not done, and that the refs are c.Refs by name, commit and generation:
	// ErrHomeChanged, ErrNotFound with no move, ErrMoveDiffers, ErrHoldLost, ErrLandsOpen, ErrRefsMoved, in that order. A repository that is
	// closed towards c.Kid already is no error, and another home is *HomeElsewhere.
	CloseHome(ctx context.Context, c HomeClose, e AuditEntry) error
	// ClosedHome reads a repository that is closed towards kid. ErrHomeHere, ErrClosedToOther.
	ClosedHome(ctx context.Context, repo, kid string) (ClosedHome, error)
	// RekeyClosed closes a repository towards k.Next in place of k.Kid and stores e, in one unit. ErrHomeHere,
	// ErrClosedToOther, *HomeElsewhere when the home is not k.Home, and ErrHomeChanged.
	RekeyClosed(ctx context.Context, k HomeRekey, e AuditEntry) error
	// OpenHome gives each ref of o.Refs a generation above o.Generation, removes the other refs, replaces the rules, forgets the home
	// with its guards and accepted commits, and stores e and one event of the kind WriterOperator for each ref that
	// changed, in one unit. ErrHomeHere, *HomeElsewhere when the home is not o.Home, and ErrHomeChanged.
	OpenHome(ctx context.Context, o HomeOpen, e AuditEntry) error
}

// HomeRekey replaces the key Kid of the server Home, towards which Repo is closed, with its key Next.
type HomeRekey struct {
	Repo, Home, HomeID, Kid, Next string
}

// HomeClosed, HomeRekeyed and HomeOpened are the starts of the Result of the audit entries with the Route HomeMoveRoute
// for CloseHome, RekeyClosed and OpenHome.
const (
	HomeClosed  = "closed"
	HomeRekeyed = "rekeyed"
	HomeOpened  = "back from"
)
