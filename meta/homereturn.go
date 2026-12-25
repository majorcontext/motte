package meta

import (
	"context"
	"crypto/rand"
	"errors"
	"time"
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
	// ErrHomeOpening is new guards for a repository whose home may not be open yet, or an open in its place.
	ErrHomeOpening = errors.New("meta: the move of the repository to its home is not finished")
	// ErrMarkOver is an open whose HomeOpen.Mark is over: the guards or an accepted commit can have changed after MarkHome.
	ErrMarkOver = errors.New("meta: the guards or the accepted commits of the repository changed since the caller marked it")
	// ErrNoPermit is an open of a closed repository without a permit of its operator, or after the end of it.
	ErrNoPermit = errors.New("meta: no permit to open the closed repository runs")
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

// HomeOpening is a move to a closed copy that the copy may not know yet. ClosedID is the Repo.HomeID of the copy while it
// is closed, and NextID is the one that it gets when it opens.
type HomeOpening struct {
	ClosedID, NextID string
	Guards           HomeGuards
}

// HomePermit lets the server with the key Kid open the closed repository Repo again, for the time For.
type HomePermit struct {
	Repo, HomeID, Kid string
	For               time.Duration
}

// ClosedHome is what a repository with a home elsewhere holds from its time as the home. Generation is at least each
// generation that this server gave.
type ClosedHome struct {
	Home, HomeID string
	Refs         []Ref
	Rules        RefRules
	Generation   int64
}

// HomeOpen makes this server the home of Repo again, in place of Home, which is closed with Refs, Rules and Generation.
// The refs whose names start with Keep are no part of it. With a Kid, it is this server that is closed, towards that key,
// and Home has moved Repo here again. NextID becomes the Repo.HomeID; empty takes a new one. A Mark is the one that
// the caller took before it read the guards and the accepted commits to compare Refs with.
type HomeOpen struct {
	Repo, Home, HomeID, Keep string
	Kid, NextID              string
	Refs                     []Ref
	Rules                    RefRules
	Generation               int64
	Mark                     string
}

// HomeReturnStore takes a repository back from its home. The home closes before the other server opens, so no
// two servers take writes at one time. Its methods take the repository text, and answer ErrRepoDeleted and ErrNotFound.
type HomeReturnStore interface {
	// ProvenCommits lists the commits that AddProven stored, in the order of their names.
	ProvenCommits(ctx context.Context, repo string) ([]string, error)
	// AddProven stores commits that this server holds with all that they reach. A stored one stays, because no object of a
	// repository goes before the repository. ErrNotFound for a repository with no home elsewhere. A closed one takes them.
	AddProven(ctx context.Context, repo string, commits []string) error
	// CloseHome makes the server of the move the home of the repository, ends the move and stores e, in one unit. It needs
	// a move with c.Kid, the hold, no land that is not done, and that the refs are c.Refs by name, commit and generation:
	// ErrHomeChanged, ErrNotFound with no move, ErrMoveDiffers, ErrHoldLost, ErrLandsOpen, ErrRefsMoved, in that order. A repository that is
	// closed towards c.Kid already is no error, and another home is *HomeElsewhere.
	CloseHome(ctx context.Context, c HomeClose, e AuditEntry) error
	// ClosedHome reads a repository that is closed towards kid. ErrHomeHere, ErrClosedToOther, and
	// ErrHomeChanged when it opened and closed again during the read.
	ClosedHome(ctx context.Context, repo, kid string) (ClosedHome, error)
	// RekeyClosed closes a repository towards k.Next in place of k.Kid and stores e, in one unit. ErrHomeHere,
	// ErrClosedToOther, *HomeElsewhere when the home is not k.Home, and ErrHomeChanged.
	RekeyClosed(ctx context.Context, k HomeRekey, e AuditEntry) error
	// MarkHome stores a new mark of repo and returns it. Each write of its guards or of an accepted commit ends the mark, also
	// one that began before MarkHome and commits after it, so what a caller reads between MarkHome and an OpenHome with the
	// mark is what holds at the open. ErrHomeHere and ErrHomeChanged.
	MarkHome(ctx context.Context, repo, homeID string) (string, error)
	// OpenHome keeps the refs, the accepted commits and the tips of here as the ReplacedRefs, in place of the earlier ones,
	// gives each ref of o.Refs a generation above o.Generation, removes the other refs, replaces the rules, forgets the home
	// with its guards and accepted commits, and stores e and one event of the kind WriterOperator for each ref that
	// changed, in one unit. ErrHomeHere, *HomeElsewhere when the home is not o.Home, ErrHomeChanged and ErrHomeOpening. With
	// a non-empty o.Mark that is over, ErrMarkOver. With a Kid also ErrClosedToOther and ErrNoPermit, and an open that o.NextID shows as done is no error.
	OpenHome(ctx context.Context, o HomeOpen, e AuditEntry) error
	// PermitOpen lets the key of p open the repository that is closed towards it, and stores e, in one unit. A new
	// permit replaces the last one. ErrHomeHere, ErrClosedToOther, ErrHomeChanged.
	PermitOpen(ctx context.Context, p HomePermit, e AuditEntry) error
	// OpenPermit answers the home and the home ID of a repository that is closed towards kid while a permit for it runs.
	// ErrHomeHere, ErrClosedToOther, ErrNoPermit.
	OpenPermit(ctx context.Context, repo, kid string) (home, homeID string, err error)
	// OpeningHome reads the refs of a repository with a Repo.Opening, which its home gets. ErrHomeHere, and
	// ErrHomeChanged for a repository without one or with another Repo.HomeID.
	OpeningHome(ctx context.Context, repo, homeID string) (ClosedHome, error)
	// FinishOpen ends the Repo.Opening of repo, whose guards hold from then on. A repeat is no error. ErrHomeHere,
	// ErrHomeChanged.
	FinishOpen(ctx context.Context, repo, homeID string) error
}

// NewHomeMark returns a random HomeOpen.Mark.
func NewHomeMark() string { return "mk_" + rand.Text() }

// HomeRekey replaces the key Kid of the server Home, towards which Repo is closed, with its key Next.
type HomeRekey struct {
	Repo, Home, HomeID, Kid, Next string
}

// HomeClosed, HomeRekeyed, HomeOpened, HomePermitted and HomeReopened are the starts of the Result of the audit entries
// with the Route HomeMoveRoute for CloseHome, RekeyClosed, OpenHome, PermitOpen and an OpenHome with a Kid.
const (
	HomeClosed  = "closed"
	HomeRekeyed = "rekeyed"
	HomeOpened  = "back from"

	HomePermitted = "open permitted to"
	HomeReopened  = "opened for"
)
