// Package meta is the metadata seam of the store service: repositories,
// workspaces and their epoch fence, op heads, refs and the pack listing. A
// Store keeps small mutable records, never object data. Implementations:
// PostgreSQL (internal/meta/postgres) and SQLite (meta/sqlite). docs/architecture.md, section
// Backends, is the contract of every method.
package meta

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"time"
)

var (
	// ErrNotFound is a read of a record that does not exist.
	ErrNotFound = errors.New("meta: not found")
	// ErrExists is a create of a record that exists.
	ErrExists = errors.New("meta: already exists")
	// ErrGone is a workspace that was deleted.
	ErrGone = errors.New("meta: workspace deleted")
	// ErrClaimLost is a write or claim whose epoch is not the stored one.
	ErrClaimLost = errors.New("meta: claim lost")
	// ErrNotBound is a request of a node on a placement that no node has.
	ErrNotBound = errors.New("meta: placement not bound to a node")
	// ErrBoundElsewhere is a request of a node on a placement that another node has.
	ErrBoundElsewhere = errors.New("meta: placement bound to another node")
	// ErrWorkspaceConflict is a claim whose owner or repo differs from the stored one.
	ErrWorkspaceConflict = errors.New("meta: workspace owner or repo differs")
	// ErrWrongRepo is a grant whose repo is not the repo of the workspace.
	ErrWrongRepo = errors.New("meta: workspace is on another repo")
	// ErrEventsPruned is a read of events from a sequence that retention removed.
	ErrEventsPruned = errors.New("meta: events pruned")
	// ErrManifestStale is a manifest write whose expected generation is not the stored one.
	ErrManifestStale = errors.New("meta: manifest generation conflict")
	// ErrSearchLate is a search manifest swap after its deadline, or one that names a file that a collector deletes.
	ErrSearchLate = errors.New("meta: search manifest swap too late")
	// ErrLeaseHeld is a lease or cursor write by an owner that does not hold the lease.
	ErrLeaseHeld = errors.New("meta: lease held by another owner")
	// ErrRepoDeleted is a read or write of a repository that DeleteRepo deleted. It wraps ErrNotFound.
	ErrRepoDeleted = fmt.Errorf("%w: repository deleted", ErrNotFound)
	// ErrRefFixed is a write that moves or deletes a ref that a fixed pattern of its repository matches.
	ErrRefFixed = errors.New("meta: ref fixed")
	// ErrGrantEnded is a change of the ref rules that came to its place among the writes after the end of its grant.
	ErrGrantEnded = errors.New("meta: the grant ended before the change")
)

// The kinds of writer that an Event records. Each is the scope of the grant
// that wrote the ref.
const (
	WriterNode     = "node"
	WriterMerge    = "merge"
	WriterWrite    = "write"
	WriterOperator = "operator"
	WriterImport   = "import"
)

// RefConflict is a lost ref compare-and-swap. Current is nil when the ref is absent.
type RefConflict struct{ Current *Ref }

func (*RefConflict) Error() string { return "meta: ref generation conflict" }

// OpHeadsConflict is a lost op-heads compare-and-swap. Current is nil when no row exists.
type OpHeadsConflict struct{ Current *OpHeads }

func (*OpHeadsConflict) Error() string { return "meta: op heads generation conflict" }

// HomeElsewhere is a read or a write of the refs, the lands or the protected refs of a repository whose home is the
// server that Home names.
type HomeElsewhere struct{ Home string }

func (e *HomeElsewhere) Error() string {
	return fmt.Sprintf("meta: the home of the repository is the server %q", e.Home)
}

// Repo is a repository that the store created. CreatedAt is set by the backend. Home is the name of the server that
// owns the refs, and empty when it is this one. HomeID names the time since the home last changed, and is empty before the
// first change; a create ignores it. Guards are nil for a repository of this server and for one that has no guards yet.
type Repo struct {
	Path, Name, Owner string
	CreatedAt         time.Time
	Home, HomeID      string
	Guards            *HomeGuards
	// Opening is set between SwitchHome to a closed copy and FinishOpen. The copy at Home may still be closed then, and
	// Guards is nil.
	Opening *HomeOpening
}

// RefRules are the ref patterns of a repository: ref names, or prefixes that end in "*". A Fixed ref can be created and
// never moves or goes away after that.
type RefRules struct{ Protected, Fixed []string }

// RepoDeletion is the tombstone of a deleted repository. FinishedAt is zero until FinishRepoDelete. Cursor is the
// opaque place where the cleanup stopped.
type RepoDeletion struct {
	Repo                  string
	DeletedAt, FinishedAt time.Time
	Cursor                string
}

// PurgeResult is the answer of PurgeRepo: the rows that it changed, and the id of the last user token that it
// examined, empty when the scan of tokens has ended.
type PurgeResult struct {
	Changed int
	Tokens  string
}

// Workspace is the state that a claim returns.
type Workspace struct {
	Epoch uint64
	// Placement is 0, and Node is empty, when no claim of the epoch gave one.
	Placement uint64
	Node      string
	Op        string
	Snapshot  string
}

// Claim is one claim of a workspace. Placement and Node are optional, and Node needs a Placement.
type Claim struct {
	Epoch     uint64
	Placement uint64
	Node      string
	Owner     string
	Repo      string
	// Creator is the person that the workspace writes for.
	Creator string
}

// Place is one try to run a workspace at an epoch, and the node that asks. A zero Placement stands for every
// placement, and an empty Node for every node.
type Place struct {
	Placement uint64
	Node      string
}

// Ref is one ref of a repository.
type Ref struct {
	Name       string
	Commit     string
	Generation int64
	// Position is the position that a numbered write gave to Commit, and 0 when it gave none.
	Position int64
}

// OpHeads is the head set of the op log of a workspace.
type OpHeads struct {
	Epoch      uint64
	Generation int64
	Heads      []string
}

// Partitions is the number of event partitions of a store. The partition of a
// ref is fixed by its repo and name, so every event of one ref is in one
// partition and in order. Changing the number is a migration.
const Partitions = 64

// Partition returns the event partition of a ref: the FNV-1a hash of the repo,
// a zero byte and the name, modulo Partitions.
func Partition(repo, ref string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(repo + "\x00" + ref))
	return int(h.Sum32() % Partitions)
}

// Event is one change of a ref. Its identity is Partition and Seq. Seq starts
// at 1 in each partition and has no gap there, and it follows commit order
// within the partition. No order holds across partitions. Old is empty for a
// create, and New is empty for a delete. For a delete Generation is the
// generation that the ref had. Kind is a Writer constant.
type Event struct {
	Partition  int
	Seq        int64
	Repo, Ref  string
	Old, New   string
	Generation int64
	Kind       string
	At         time.Time
	// Position is the position of New on the ref, and 0 when the write gave none.
	Position int64
}

// Subscription is a registered receiver. Cursors holds one cursor for each
// partition: the Seq of the last event of that partition that the receiver
// acknowledged. Repo is empty for every repo.
type Subscription struct {
	ID, URL, Secret, Repo string
	CreatedAt             time.Time
	Cursors               []int64
}

// Lease is the right to deliver one partition of a subscription, with the cursor of that partition.
type Lease struct {
	ID, URL, Secret, Repo string
	Partition             int
	Cursor                int64
}

// Retired is a file of a repo that no manifest needs. Key is relative to the prefix of the repo.
type Retired struct {
	Key string
	At  time.Time
	// Deleting is set by BeginDelete: a collector has taken the file and is deleting it.
	Deleting   bool
	DeletingAt time.Time
}

// Manifest is the stored pack manifest of a repo. The store keeps Body as opaque bytes. Generation starts at 1. A repo
// that has only bodies that no pack holds has Generation 0, no Body and Pending above 0.
type Manifest struct {
	Generation int64
	Body       []byte
	Pending    int64
}

// Layer is the record of a workspace layer: the tree of the ignored directories that a workspace packed, named by the key
// of the inputs that built it. Key and Tree are opaque text here. Files and Bytes count the entries and the bytes of the
// tree. A stored row never changes except LastUsedAt.
type Layer struct {
	Key, Tree string
	// BaseKey groups the layers that differ only in their input files. It is empty for a row that has none.
	BaseKey               string
	Files, Bytes          int64
	CreatedAt, LastUsedAt time.Time
}

// ErrChunkGone is a layer chunk that has no row, or whose object a collector deletes or deleted.
var ErrChunkGone = errors.New("meta: layer chunk is gone")

// LayerChunk is the record of one chunk of the layers of a repo. Name says what it holds. Object is the key of its
// object relative to the prefix of the repo, and Digest the SHA-256 of the Stored bytes of the object.
type LayerChunk struct {
	Name, Object, Digest string
	Stored, Plain, Blobs int64
}

// ChunkClaim is the answer to a workspace that wants to build the chunks of a layer.
type ChunkClaim int

const (
	// ChunksBusy means that another workspace builds them now.
	ChunksBusy ChunkClaim = iota
	// ChunksYours means that the caller builds them until its hold ends.
	ChunksYours
	// ChunksStored means that the layer has its list of chunks.
	ChunksStored
)

// Store is the metadata of the service. Every method that writes is one
// atomic unit, and none needs a lock or a transaction that spans calls. When
// a conditional write changes nothing, the backend reads the state once to
// pick the error. Names, repos and ids are opaque text, compared by byte.
type Store interface {
	// Ping checks that the backend answers.
	Ping(ctx context.Context) error

	// CreateRepo stores r and its ref main at commit, both or neither. It
	// returns ErrExists when r.Path or the ref exists. repoText is the text
	// form of the repo that the refs and packs name.
	CreateRepo(ctx context.Context, r Repo, repoText, commit string) error
	// Repo returns the repo at path, or ErrNotFound.
	Repo(ctx context.Context, path string) (Repo, error)
	// Repos lists every repo, newest first, ties by path descending.
	Repos(ctx context.Context) ([]Repo, error)

	// DeleteRepo writes the tombstone of repoText and deletes the repo row of path, in one unit that touches no other
	// row. A repeat returns the first tombstone. ErrNotFound when neither the row nor a tombstone exists.
	DeleteRepo(ctx context.Context, path, repoText string, now time.Time) (RepoDeletion, error)
	// RepoDeletions lists the tombstones that have no FinishedAt, oldest DeletedAt first, ties by repo text.
	RepoDeletions(ctx context.Context) ([]RepoDeletion, error)
	// AdvanceRepoDelete stores the cursor of an unfinished tombstone. ErrNotFound otherwise.
	AdvanceRepoDelete(ctx context.Context, repo, cursor string) error
	// RepoWorkspaces lists at most limit ids of the workspaces of repo after the id after, in byte order.
	RepoWorkspaces(ctx context.Context, repo, after string, limit int) ([]string, error)
	// PurgeRepo removes at most limit rows of each table of a deleted repo and examines at most limit user tokens
	// after the token id after. ErrNotFound when repo has no tombstone.
	PurgeRepo(ctx context.Context, repo string, limit int, after string) (PurgeResult, error)
	// FinishRepoDelete sets FinishedAt of the tombstone once. ErrNotFound when repo has no tombstone.
	FinishRepoDelete(ctx context.Context, repo string, now time.Time) error

	// Claim raises the epoch of workspace id to epoch, or creates the
	// workspace. The returned epoch may be higher: the caller compares it
	// with its own. owner and repo are set at the first claim. ErrGone,
	// ErrWorkspaceConflict.
	Claim(ctx context.Context, id string, epoch uint64, owner, repo string) (Workspace, error)
	// ClaimAs is Claim with the optional parts. An empty creator, and a claim below the stored epoch, keep the stored
	// creator, which never makes a conflict. Claims order by the pair of epoch and placement. A higher pair replaces the
	// stored one and its node, which is empty when the claim names none. The stored pair takes a node only while it has
	// none, so a pair never changes its node. A claim without a placement at the stored epoch changes neither. The caller
	// compares the returned pair and node with its own.
	ClaimAs(ctx context.Context, id string, c Claim) (Workspace, error)
	// At is the same store with a narrower fence: Live, Report, SwapOpHeads, SwapRef, DeleteRef, PutLayer and the writes
	// of the chunks of a layer for a workspace also need the placement of p, and answer ErrClaimLost without it. Live alone checks the node, after everything else, with
	// ErrNotBound and ErrBoundElsewhere: a pair never changes its node, so a write that holds the pair holds the node. A type that
	// embeds a Store implements At and wraps the result, because the promoted method gives the store without the wrapper.
	At(p Place) Store
	// Live checks that workspace id is on repo at epoch and not deleted.
	// ErrNotFound, ErrGone, ErrWrongRepo, ErrClaimLost, in that order. The Fence is the row that it read.
	Live(ctx context.Context, id string, epoch uint64, repo string) (Fence, error)
	// Bind gives the placement of a store at p to the node of p while it has none, and then answers as Live. p needs both.
	Bind(ctx context.Context, id string, epoch uint64, repo string) error
	// Delete marks a workspace deleted. It is idempotent, and an unknown
	// workspace is not an error.
	Delete(ctx context.Context, id string) error
	// Report stores the op and snapshot of a node report under the fence.
	// generation 0 writes only while the stored op is prev. A lower
	// generation than the stored one is dropped without an error; an equal
	// one writes again. ErrClaimLost when the fence fails.
	Report(ctx context.Context, ws string, epoch uint64, repo string, generation int64, prev, op, snapshot string) error
	// Flush is Report for the control plane. The repo is the stored one.
	// ErrNotFound, ErrGone, ErrClaimLost.
	Flush(ctx context.Context, ws string, epoch uint64, generation int64, prev, op, snapshot string) error

	// OpHeads returns the head set of ws, or ErrNotFound.
	OpHeads(ctx context.Context, ws string) (OpHeads, error)
	// SwapOpHeads replaces the head set when the stored generation is expect
	// (0 for the first write) and the fence holds. A lost swap is
	// *OpHeadsConflict. ErrClaimLost wins over it.
	SwapOpHeads(ctx context.Context, ws string, epoch uint64, repo string, expect int64, heads []string) (OpHeads, error)

	// Ref returns a ref, or ErrNotFound.
	Ref(ctx context.Context, repo, name string) (Ref, error)
	// Refs lists the refs of a repo by name.
	Refs(ctx context.Context, repo string) ([]Ref, error)
	// SwapRef moves a ref to sha when its stored generation is expect (0
	// creates the ref) and the fence holds. A lost swap is *RefConflict.
	// ErrClaimLost wins over it.
	SwapRef(ctx context.Context, ws string, epoch uint64, repo, name string, expect int64, sha string) (Ref, error)
	// DeleteRef removes a ref when its stored generation is expect and the
	// fence holds, with the errors of SwapRef.
	DeleteRef(ctx context.Context, ws string, epoch uint64, repo, name string, expect int64) error

	// UpdateRef is a ref write with no workspace and no
	// fence. It moves ref name from commit old to commit new. An empty old
	// creates the ref and an empty new deletes it. A ref whose commit is not
	// old is *RefConflict. Every write takes a new generation and appends one
	// event of the writer kind, WriterWrite or WriterMerge. A non-nil actor also appends one audit entry in the same
	// transaction, with the Route RefAuditRoute, the Result of RefAuditResult and the time of the store; a lost
	// write appends none.
	UpdateRef(ctx context.Context, repo, name, old, new, kind string, actor *Actor) (Ref, error)

	// MergeRef is SwapRef without a workspace fence: it needs only the
	// stored generation to be expect. The event kind is WriterMerge.
	MergeRef(ctx context.Context, repo, name string, expect int64, sha string) (Ref, error)
	// MergeDeleteRef is DeleteRef without a workspace fence. A non-nil actor also appends one audit entry in the same
	// unit, with the Result "deleted"; a lost delete appends none.
	MergeDeleteRef(ctx context.Context, repo, name string, expect int64, kind string, actor *Actor) error

	// RefRules returns the ref patterns of repo, empty when none.
	RefRules(ctx context.Context, repo string) (RefRules, error)
	// SetProtectedRefs replaces the protected ref patterns of repo. until is the end of the grant of the caller. It is
	// ErrGrantEnded, and changes nothing, when the clock of the database is not before until once no other write can come
	// between, so a change that waited never follows one that was sent after until.
	SetProtectedRefs(ctx context.Context, repo string, patterns []string, until time.Time) error
	// SetFixedRefs replaces the fixed ref patterns of repo until the same time and stores e in the same unit. Every method that moves or
	// deletes a ref reads the patterns in the unit of its write and answers ErrRefFixed on a match, after
	// ErrRepoDeleted and *HomeElsewhere and before each other refusal. A create passes.
	SetFixedRefs(ctx context.Context, repo string, patterns []string, until time.Time, e AuditEntry) error

	// Events lists at most limit events of one partition with Seq above
	// after, oldest first. ErrEventsPruned when after is below the last
	// pruned Seq of the partition.
	Events(ctx context.Context, partition int, after int64, limit int) ([]Event, error)
	// EventHeads returns the newest Seq of each partition, 0 for none.
	EventHeads(ctx context.Context) ([]int64, error)
	// PruneEvents removes the events written before the time and records the
	// highest removed Seq of each partition.
	PruneEvents(ctx context.Context, before time.Time) error

	// CreateSubscription stores s with each cursor at the newest Seq of its
	// partition. ErrExists when the id exists. The returned value has
	// Cursors and CreatedAt.
	CreateSubscription(ctx context.Context, s Subscription) (Subscription, error)
	// UpdateSubscription replaces the URL, the secret and the repo of subscription id and keeps its cursors and
	// CreatedAt. ErrNotFound when it is absent.
	UpdateSubscription(ctx context.Context, s Subscription) (Subscription, error)
	// Subscriptions lists every subscription, oldest first, ties by id.
	Subscriptions(ctx context.Context) ([]Subscription, error)
	// DeleteSubscription removes a subscription and its cursors. ErrNotFound when it is absent.
	DeleteSubscription(ctx context.Context, id string) error
	// AcquireLease gives owner the lease of one partition of subscription id
	// until the time until, when no owner holds it at now or owner holds
	// it. It returns the lease with the cursor. ErrNotFound, ErrLeaseHeld.
	AcquireLease(ctx context.Context, id string, partition int, owner string, now, until time.Time) (Lease, error)
	// AdvanceCursor raises the cursor of one partition of subscription id to
	// cursor while owner holds its lease. A lower cursor changes nothing.
	// ErrNotFound, ErrLeaseHeld.
	AdvanceCursor(ctx context.Context, id string, partition int, owner string, cursor int64) error

	// PutLayer stores l for repo under the fence of workspace ws, and returns the stored row. The first writer of a
	// key wins: a later write of the same key changes nothing and returns the first row, whatever its tree. A deleted
	// repo is ErrRepoDeleted, and a lost fence is ErrClaimLost. CreatedAt and LastUsedAt are set by the backend.
	PutLayer(ctx context.Context, ws string, epoch uint64, repo string, l Layer) (Layer, error)
	Layer(ctx context.Context, repo, key string) (Layer, error)
	Layers(ctx context.Context, repo string) ([]Layer, error)
	// LayersByBase returns at most limit rows of repo with the base key, most recently used first, then by key.
	LayersByBase(ctx context.Context, repo, baseKey string, limit int) ([]Layer, error)
	TouchLayer(ctx context.Context, repo, key string, at time.Time) error
	DeleteLayer(ctx context.Context, repo, key string) error
	// DeleteLayerIfUnused deletes the row only when its LastUsedAt is not after lastUsed, so a row that a reader used since
	// a listing stays. A missing row, or one that was used, is no error.
	DeleteLayerIfUnused(ctx context.Context, repo, key string, lastUsed time.Time) error
	// ClaimLayerChunks lets one workspace at a time build the chunks of a layer. It gives ws the claim for hold when the
	// layer has no list and no other workspace has a claim that has not ended; the holder extends its claim with the same
	// call. A missing layer is ErrNotFound. The claim saves work and guards nothing.
	ClaimLayerChunks(ctx context.Context, ws string, epoch uint64, repo, key string, hold time.Duration) (ChunkClaim, error)
	// PutLayerChunk stores c for repo under the fence of ws, removes its object from the retired files, and returns the
	// stored row. The first writer of a name wins; a later one renews the time of the row, and its object stays retired.
	// ErrChunkGone means that the name has no row and that the object of c is not among the retired files, or that a
	// collector deletes it: a caller that stalled past the grace must not store a row whose object is gone.
	PutLayerChunk(ctx context.Context, ws string, epoch uint64, repo string, c LayerChunk) (LayerChunk, error)
	// RenewLayerChunk returns the row of a chunk after it renewed its time, or ErrNotFound.
	RenewLayerChunk(ctx context.Context, ws string, epoch uint64, repo, name string) (LayerChunk, error)
	LayerChunk(ctx context.Context, repo, name string) (LayerChunk, error)
	// PutLayerChunkList stores names as the chunks of a layer, in this order, and returns the stored list. The first list
	// of a layer wins and goes with the row of the layer. It stores nothing and returns ErrChunkGone when a chunk has no
	// row, and ErrNotFound when the layer has none. A tree that is not empty must be that of the row when the list is
	// stored, else it is ErrNotFound too: a key can lose its row and get one with another tree while a caller packs.
	PutLayerChunkList(ctx context.Context, ws string, epoch uint64, repo, key, tree string, names []string) ([]LayerChunk, error)
	// LayerChunkList returns the chunks of a layer in order, or ErrNotFound when it has no list.
	LayerChunkList(ctx context.Context, repo, key string) ([]LayerChunk, error)
	// DropLayerChunks removes at most limit chunks of repo that no list names and that nobody stored or renewed since
	// before, and records their objects as retired at at. It returns how many it removed. A list and a removal of one of
	// its chunks exclude each other.
	DropLayerChunks(ctx context.Context, repo string, before, at time.Time, limit int) (int, error)

	LandStore
	UserTokenStore
	KeyStore
	AuditStore
	PositionStore
	HistoryMarkStore
	HomeRefStore
	HomeActorStore
	RepoMoveStore
	HomeReturnStore

	// Manifest returns the manifest of a repo, or ErrNotFound.
	Manifest(ctx context.Context, repo string) (Manifest, error)
	// SwapManifest stores body as the manifest of repo when the stored generation is expect (0 when none is stored),
	// and returns the new generation. A lost swap is ErrManifestStale.
	SwapManifest(ctx context.Context, repo string, expect int64, body []byte) (int64, error)
	// RetireFiles records keys as retired at at. A key that is already recorded and not deleting takes the new time.
	RetireFiles(ctx context.Context, repo string, keys []string, at time.Time) error
	// RetiredFiles lists at most limit retired files of a repo that were retired at or before retiredBefore and that no
	// collector owns, which are the files that BeginDelete would mark: a file that is not deleting, or is deleting since
	// staleBefore or earlier. It lists them oldest first, then by key.
	RetiredFiles(ctx context.Context, repo string, retiredBefore, staleBefore time.Time, limit int) ([]Retired, error)
	// BeginDelete marks each of keys as deleting at now, and returns the keys that it marked. It skips a key that is
	// deleting since after staleBefore, which another collector owns, and a key retired after retiredBefore, which a writer used and retired again. Of concurrent callers, exactly one marks a key.
	BeginDelete(ctx context.Context, repo string, keys []string, now, staleBefore, retiredBefore time.Time) ([]string, error)
	// ForgetRetired removes keys from the retired files of a repo. A missing key is not an error.
	ForgetRetired(ctx context.Context, repo string, keys []string) error
	// ManifestRepos lists the text of every repo that has a manifest, in byte order.
	ManifestRepos(ctx context.Context) ([]string, error)
	// SearchManifest returns the search manifest of a ref of a repo, or ErrNotFound.
	SearchManifest(ctx context.Context, repo, ref string) (Manifest, error)
	// SwapSearchManifest stores body, at most MaxSearchManifest bytes, as the search manifest of a ref when the stored
	// generation is expect (0 when none is stored), and returns the new generation. In the same transaction it removes
	// named from the retired files and records retired as retired at at. It refuses with ErrSearchLate when its deadline
	// notAfter has passed, or when a collector deletes a key of named, so a file that a collector may delete is never
	// named. SQLite and PostgreSQL read the wall clock of the process last before the write commits; D1 reads the clock
	// of the database once, in the statement that moves the generation. A lost swap is ErrManifestStale.
	SwapSearchManifest(ctx context.Context, repo, ref string, expect int64, body []byte, named, retired []string, at, notAfter time.Time) (int64, error)
}

// MaxSearchManifest is the largest body of a search manifest.
const MaxSearchManifest = 16 << 10

// Fence is the state of a workspace row that every fenced write checks. A
// backend reads it after a conditional write changed nothing, and these
// methods pick the error, so every backend gives the same precedence.
type Fence struct {
	Epoch       uint64
	Placement   uint64
	Node        string
	Repo        string
	Deleted     bool
	RepoDeleted bool
}

// Live is the answer of Store.Live for a store at p.
func (f Fence) Live(epoch uint64, repo string, p Place) error {
	switch {
	case f.RepoDeleted:
		return ErrRepoDeleted
	case f.Deleted:
		return ErrGone
	case f.Repo != repo:
		return ErrWrongRepo
	case f.Epoch != epoch, p.Placement != 0 && f.Placement != p.Placement:
		return ErrClaimLost
	case p.Node != "" && f.Node == "":
		return ErrNotBound
	case p.Node != "" && f.Node != p.Node:
		return ErrBoundElsewhere
	}
	return nil
}

// WriteLost is the error of a write that changed nothing: ErrClaimLost when
// the fence no longer holds, and nil when the write lost on its own
// condition. A missing workspace also fails the fence.
func (f Fence) WriteLost(epoch uint64, repo string, placement uint64) error {
	if f.RepoDeleted {
		return ErrRepoDeleted
	}
	if f.Live(epoch, repo, Place{Placement: placement}) != nil {
		return ErrClaimLost
	}
	return nil
}

// FlushLost is the error of a flush that changed nothing.
func (f Fence) FlushLost(epoch uint64) error {
	switch {
	case f.RepoDeleted:
		return ErrRepoDeleted
	case f.Deleted:
		return ErrGone
	case f.Epoch != epoch:
		return ErrClaimLost
	}
	return nil
}
