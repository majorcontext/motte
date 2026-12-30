// Package api holds the wire types and error codes of the /v1 routes.
package api

import (
	"encoding/json"
	"net/http"
	"time"
)

// Code is a wire error code.
type Code string

const (
	CodeNotFound           Code = "vcs_not_found"
	CodePathNotFound       Code = "vcs_path_not_found"
	CodeGenerationConflict Code = "vcs_generation_conflict"
	CodeClaimLost          Code = "vcs_claim_lost"
	CodeBoundElsewhere     Code = "vcs_bound_elsewhere"
	CodeNodeKeysOff        Code = "vcs_node_keys_off"
	CodeNotBound           Code = "vcs_not_bound"
	CodeTicketRefused      Code = "vcs_ticket_refused"
	CodeKeyRevoked         Code = "vcs_key_revoked"
	CodeNodeKeyLimit       Code = "vcs_node_key_limit"
	CodeSmallFull          Code = "vcs_small_full"
	CodeSmallRefused       Code = "vcs_small_refused"
	CodeSmallExpired       Code = "vcs_small_expired"
	CodeSmallEpoch         Code = "vcs_small_epoch"
	CodeObjectInvalid      Code = "vcs_object_invalid"
	CodeObjectTooLarge     Code = "vcs_object_too_large"
	CodeRepoForbidden      Code = "vcs_repo_forbidden"
	CodeWorkspaceConflict  Code = "vcs_workspace_conflict"
	CodeWorkspaceDeleted   Code = "vcs_workspace_deleted"
	CodeRefProtected       Code = "vcs_ref_protected"
	CodeRefFixed           Code = "vcs_ref_fixed"
	CodeLayerIncomplete    Code = "vcs_layer_incomplete"
	CodeLayerQuota         Code = "vcs_layer_quota"
	CodeLayerTimeout       Code = "vcs_layer_timeout"
	CodeRepoDeleted        Code = "vcs_repo_deleted"
	CodeEventsPruned       Code = "vcs_events_pruned"
	CodeLandConflict       Code = "vcs_land_conflict"
	CodeLandStale          Code = "vcs_land_stale"
	CodeLandInvalid        Code = "vcs_land_invalid"
	CodeLandTimeout        Code = "vcs_land_timeout"
	CodeLandPending        Code = "vcs_land_pending"
	CodeLandAcknowledged   Code = "vcs_land_acknowledged"
	CodeNotFastForward     Code = "vcs_ref_not_fast_forward"
	CodeRangeTooLarge      Code = "vcs_range_too_large"
	CodePositionsPending   Code = "vcs_positions_pending"
	CodeUnauthorized       Code = "unauthorized"
	CodeInvalidBody        Code = "invalid_body"
	CodeBusy               Code = "vcs_busy"
	CodeHomeElsewhere      Code = "vcs_home_elsewhere"
	CodeHomeCopying        Code = "vcs_home_copying"
	CodeHomePushing        Code = "vcs_home_pushing"
	CodeHomeUnavailable    Code = "vcs_home_unavailable"
	CodeHomeRefRewritten   Code = "vcs_home_ref_rewritten"
	CodeHomeRefChanged     Code = "vcs_home_ref_changed"
	CodeHomeMoveRefused    Code = "vcs_home_move_refused"
	CodeInternal           Code = "internal_error"
	CodeMethodNotAllowed   Code = "method_not_allowed"
	CodeSearchInvalid      Code = "vcs_search_invalid"
	CodeSearchUnindexed    Code = "vcs_search_unindexed"
	CodeSearchUnavailable  Code = "vcs_search_unavailable"
	CodeHistoryIncomplete  Code = "vcs_history_incomplete"
	CodeHistoryTooLarge    Code = "vcs_history_too_large"
	CodeHistoryTimeout     Code = "vcs_history_timeout"
)

var statuses = map[Code]int{
	CodeSearchInvalid:      http.StatusBadRequest,
	CodeHistoryIncomplete:  http.StatusConflict,
	CodeHistoryTooLarge:    http.StatusRequestEntityTooLarge,
	CodeHistoryTimeout:     http.StatusGatewayTimeout,
	CodeSearchUnindexed:    http.StatusConflict,
	CodeSearchUnavailable:  http.StatusServiceUnavailable,
	CodeNotFound:           http.StatusNotFound,
	CodePathNotFound:       http.StatusNotFound,
	CodeGenerationConflict: http.StatusConflict,
	CodeClaimLost:          http.StatusConflict,
	CodeBoundElsewhere:     http.StatusConflict,
	CodeNodeKeysOff:        http.StatusBadRequest,
	CodeNotBound:           http.StatusConflict,
	CodeTicketRefused:      http.StatusForbidden,
	CodeKeyRevoked:         http.StatusConflict,
	CodeNodeKeyLimit:       http.StatusConflict,
	CodeSmallFull:          http.StatusServiceUnavailable,
	CodeSmallRefused:       http.StatusConflict,
	CodeSmallExpired:       http.StatusGone,
	CodeSmallEpoch:         http.StatusBadRequest,
	CodeObjectInvalid:      http.StatusBadRequest,
	CodeObjectTooLarge:     http.StatusRequestEntityTooLarge,
	CodeRepoForbidden:      http.StatusForbidden,
	CodeWorkspaceConflict:  http.StatusConflict,
	CodeWorkspaceDeleted:   http.StatusGone,
	CodeRefProtected:       http.StatusForbidden,
	CodeRefFixed:           http.StatusForbidden,
	CodeLayerIncomplete:    http.StatusConflict,
	CodeLayerQuota:         http.StatusInsufficientStorage,
	CodeLayerTimeout:       http.StatusGatewayTimeout,
	CodeRepoDeleted:        http.StatusGone,
	CodeEventsPruned:       http.StatusGone,
	CodeLandConflict:       http.StatusConflict,
	CodeLandStale:          http.StatusConflict,
	CodeLandInvalid:        http.StatusBadRequest,
	CodeLandTimeout:        http.StatusGatewayTimeout,
	CodeLandPending:        http.StatusConflict,
	CodeLandAcknowledged:   http.StatusGone,
	CodeUnauthorized:       http.StatusUnauthorized,
	CodeInvalidBody:        http.StatusBadRequest,
	CodeBusy:               http.StatusServiceUnavailable,
	CodeHomeElsewhere:      http.StatusConflict,
	CodeHomeCopying:        http.StatusServiceUnavailable,
	CodeHomePushing:        http.StatusServiceUnavailable,
	CodeHomeUnavailable:    http.StatusServiceUnavailable,
	CodeHomeRefRewritten:   http.StatusConflict,
	CodeHomeRefChanged:     http.StatusConflict,
	CodeHomeMoveRefused:    http.StatusConflict,
	CodeInternal:           http.StatusInternalServerError,
	CodeMethodNotAllowed:   http.StatusMethodNotAllowed,
	CodeNotFastForward:     http.StatusConflict,
	CodeRangeTooLarge:      http.StatusRequestEntityTooLarge,
	CodePositionsPending:   http.StatusConflict,
}

// Status is the HTTP status of c. An unknown code is 500.
func (c Code) Status() int {
	if s, ok := statuses[c]; ok {
		return s
	}
	return http.StatusInternalServerError
}

// ErrorBody is the body of every error response. A CodeGenerationConflict of a
// ref sets Details["ref"] to the stored Ref; the refusal of a guard or of a
// move sets it to the name of the ref. Details["commit"] of CodeHomeCopying only
// shows progress, and the caller repeats the same request. For a read of a ref
// it is not the answer: it does not show that a guard accepts the move, and it
// can differ from the commit of the ref.
type ErrorBody struct {
	Error Error `json:"error"`
}

type Error struct {
	Code    Code           `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details"`
}

func (e *Error) Error() string { return string(e.Code) + ": " + e.Message }

// OpHeads is the head set of the op log of a workspace. Generation starts at 1.
type OpHeads struct {
	Epoch      uint64   `json:"epoch"`
	Generation int64    `json:"generation"`
	Heads      []string `json:"heads"`
}

// SwapOpHeadsRequest is the body of PUT /v1/vcs/op-heads. ExpectGeneration is
// 0 for the first write.
type SwapOpHeadsRequest struct {
	ExpectGeneration int64    `json:"expect_generation"`
	Heads            []string `json:"heads"`
}

type CommitSmallItem struct {
	Scope  string `json:"scope"`
	Kind   string `json:"kind"`
	ID     string `json:"id"`
	Type   string `json:"type,omitempty"`
	Offset int    `json:"offset"`
	Length int    `json:"length"`
}

type CommitSmallRequest struct {
	ID               string            `json:"id"`
	Digest           string            `json:"digest"`
	Epoch            uint64            `json:"epoch"`
	ExpectGeneration int64             `json:"expect_generation"`
	Heads            []string          `json:"heads"`
	Items            []CommitSmallItem `json:"items"`
	Body             string            `json:"body"`
}

type CommitSmallReceipt struct {
	ID         string   `json:"id"`
	Digest     string   `json:"digest"`
	Epoch      uint64   `json:"epoch"`
	Generation int64    `json:"generation"`
	Heads      []string `json:"heads"`
	Repeat     bool     `json:"repeat"`
}

// SetWorkspaceRequest is the body of PUT /v1/vcs/workspace. Generation is that
// of the op-heads swap of Op.
type SetWorkspaceRequest struct {
	Op         string `json:"op"`
	Commit     string `json:"commit"`
	Generation int64  `json:"generation"`
}

// PutLayerRequest is the body of PUT /v1/vcs/layers/{key}. Tree is 40 lowercase hex digits.
// Base is the optional base key of the layer: 64 lowercase hex digits. The first writer of a key decides its base.
type PutLayerRequest struct {
	Tree  string `json:"tree"`
	Files int64  `json:"files"`
	Bytes int64  `json:"bytes"`
	Base  string `json:"base,omitempty"`
}

// Layer is a stored workspace layer. A stored layer names a tree whose every object the store holds.
type Layer struct {
	Key        string    `json:"key"`
	Base       string    `json:"base,omitempty"`
	Tree       string    `json:"tree"`
	Files      int64     `json:"files"`
	Bytes      int64     `json:"bytes"`
	CreatedAt  time.Time `json:"created_at"`
	LastUsedAt time.Time `json:"last_used_at"`
}

// Layers is the answer of GET /v1/vcs/layers?base=KEY: the layers of the repository with that base key, most recently used first.
type Layers struct {
	Layers []Layer `json:"layers"`
}

// The states of a LayerChunkClaim.
const (
	// LayerChunksBuild means that the workspace has the claim to build the chunks of the layer for 5 minutes. The same call extends it.
	LayerChunksBuild = "build"
	// LayerChunksBusy means that another workspace has the claim.
	LayerChunksBusy = "busy"
	// LayerChunksStored means that the layer has its list of chunks.
	LayerChunksStored = "stored"
)

// LayerChunkClaim is the answer of POST /v1/vcs/layers/{key}/chunks.
type LayerChunkClaim struct {
	State string `json:"state"`
}

// LayerChunk describes a stored chunk of workspace layers. Digest is the SHA-256 of its Stored bytes, which decode to
// Plain bytes with Blobs contents.
type LayerChunk struct {
	Name   string `json:"name"`
	Digest string `json:"digest"`
	Stored int64  `json:"stored"`
	Plain  int64  `json:"plain"`
	Blobs  int64  `json:"blobs"`
}

// LayerChunks is the list of the chunks of a layer.
type LayerChunks struct {
	Chunks []LayerChunk `json:"chunks"`
}

// PutLayerChunksRequest names the chunks of a layer, at most 128 and each once. The server fills in the rest.
type PutLayerChunksRequest struct {
	Chunks []string `json:"chunks"`
	// Tree is the tree that the chunks were packed from. When it is set and the layer has another one, the answer is 404
	// and nothing is stored. A server before this field ignores it.
	Tree string `json:"tree,omitempty"`
}

// Ref is one ref of a repository. Commit is 40 lowercase hex digits.
// Generation is never reused, even when the ref is deleted and created again.
type Ref struct {
	RecordPending bool   `json:"record_pending,omitempty"`
	Name          string `json:"name"`
	Commit        string `json:"commit"`
	Generation    int64  `json:"generation"`
	// Protected and Fixed tell the key of another server that a write of the ref will be refused. Only such a key gets them.
	Protected bool `json:"protected,omitempty"`
	Fixed     bool `json:"fixed,omitempty"`
	// Home names the server that answered, when the repository has its home elsewhere. Only a read of one ref has it.
	Home string `json:"home,omitempty"`
	// Closed is a ref of a repository that the server of the key took back, and that takes no write here any more.
	Closed bool `json:"closed,omitempty"`
}

type Refs struct {
	Refs []Ref `json:"refs"`
}

// SwapRefRequest is the body of PUT /v1/vcs/refs/{name}. Expect is the stored
// generation, or 0 to create the ref.
type SwapRefRequest struct {
	Expect int64  `json:"expect"`
	Commit string `json:"commit"`
}

// UpstreamRequest is the body of PUT /v1/vcs/upstream/{branch}. Replace, when
// set, is the stored tip that the caller saw on a branch that its forge
// rewrote: the service then moves the tip with no ancestry walk.
type UpstreamRequest struct {
	Commit  string `json:"commit"`
	Replace string `json:"replace,omitempty"`
}

// HistoryMark is the answer of the history mark routes: the store holds every commit that Commit reaches. Commit is
// empty when no mark is recorded. Epoch rises when a deletion invalidates the mark.
type HistoryMark struct {
	Commit string `json:"commit"`
	Epoch  int64  `json:"epoch"`
}

// HistoryMarkRequest is the body of PUT /v1/vcs/history-mark: it moves the mark to Commit when the stored mark is
// ExpectCommit at ExpectEpoch.
type HistoryMarkRequest struct {
	Commit       string `json:"commit"`
	ExpectCommit string `json:"expect_commit"`
	ExpectEpoch  int64  `json:"expect_epoch"`
}

type OpObject struct {
	Data string `json:"data"`
}

// Commit is the root tree of a commit, its committer time (RFC 3339) and its parents in order.
type Commit struct {
	Tree    string   `json:"tree"`
	Time    string   `json:"time"`
	Parents []string `json:"parents"`
}

// CommitWalk is the answer of a commit walk: the raw commits breadth first, each as an Object of type commit.
type CommitWalk struct {
	Commits []Object `json:"commits"`
}

type HistorySide struct {
	Mode string `json:"mode"`
	ID   string `json:"id"`
}

type HistoryChange struct {
	Path    string       `json:"path,omitempty"`
	PathB64 string       `json:"path_b64,omitempty"`
	Old     *HistorySide `json:"old"`
	New     *HistorySide `json:"new"`
}

type Diff struct {
	From    *string         `json:"from"`
	To      string          `json:"to"`
	Changes []HistoryChange `json:"changes"`
	Next    *string         `json:"next"`
}

type LogCommit struct {
	ID      string          `json:"id"`
	Size    int64           `json:"size"`
	Data    *string         `json:"data"`
	State   string          `json:"state,omitempty"`
	Changes []HistoryChange `json:"changes,omitempty"`
}

type Log struct {
	Commits []LogCommit `json:"commits"`
	Next    *string     `json:"next"`
	End     *string     `json:"end"`
}

type MergeBaseRequest struct {
	Commits []string `json:"commits"`
}

type MergeBase struct {
	Bases []string `json:"bases"`
}

// File is one file of a commit. Data is the base64 of the content.
type File struct {
	SHA  string `json:"sha"`
	Size int64  `json:"size"`
	Data string `json:"data"`
}

// TreeEntry is one entry of a tree. Name is the base64 of the name bytes,
// which need not be UTF-8. Mode is the octal git mode.
type TreeEntry struct {
	Name string `json:"name"`
	Mode string `json:"mode"`
	SHA  string `json:"sha"`
	Size int64  `json:"size,omitempty"`
}

type Tree struct {
	SHA     string      `json:"sha"`
	Entries []TreeEntry `json:"entries"`
}

type Trees struct {
	Trees []Tree `json:"trees"`
}

type BlobsRequest struct {
	SHAs []string `json:"shas"`
}

type Blobs struct {
	Blobs []string `json:"blobs"`
}

type HasRequest struct {
	SHAs []string `json:"shas"`
}

type Has struct {
	Present []bool `json:"present"`
}

// Object is one git object. Type is commit, tree, blob or tag. Data is base64.
type Object struct {
	Type string `json:"type"`
	Data string `json:"data"`
}

type PutObjectsRequest struct {
	Objects []Object `json:"objects"`
}

type PutObjectsResponse struct {
	SHAs []string `json:"shas"`
}

// ImportPackRequest is the body of PUT /v1/vcs/packs/{pack_id}. The pack ID is
// the lowercase hex SHA-256 of the pack bytes. Both fields are base64.
type ImportPackRequest struct {
	Index string `json:"index"`
	Pack  string `json:"pack"`
}

// ImportedPack is the answer of PUT /v1/vcs/packs/{pack_id} to the key of another server. Whole says that the
// repository holds each parent of the commits of the pack. An older release answers without a body.
type ImportedPack struct {
	Whole bool `json:"whole"`
}

// CreateRepoRequest is the body of POST /v1/repos.
type CreateRepoRequest struct {
	// ID is an optional idempotency key of 8 to 64 characters of letters, digits, "_" and "-". A repeat of an ID
	// with the same name and owner answers the first path, and a repeat with another name or owner is refused.
	ID    string `json:"id,omitempty"`
	Name  string `json:"name"`
	Owner string `json:"owner"`
}

type CreateRepoResponse struct {
	Path string `json:"path"`
}

// PutRepoRequest is the body of PUT /v1/repos/{path}. Home is the name of the server that owns the refs, and empty when
// it is the server that answers. Guards are required with a home and refused without one.
type PutRepoRequest struct {
	Name   string      `json:"name"`
	Owner  string      `json:"owner"`
	Home   string      `json:"home,omitempty"`
	Guards *HomeGuards `json:"guards,omitempty"`
}

// HomeGuards is the body of PUT /v1/repos/{path}/home-guards: the refs of a home elsewhere that may not move freely, as
// ref names or prefixes that end in "*". A Forward ref moves only to a commit that descends from the last accepted one,
// and a Fixed ref never moves. Fixed wins for a ref that both name.
type HomeGuards struct {
	Forward []string `json:"forward"`
	Fixed   []string `json:"fixed"`
}

// AcceptHomeRef is the body of POST /v1/repos/{path}/home-refs/accept: To becomes the accepted commit of Ref when it is
// From now. Gone, in place of To, accepts that the ref is no more.
type AcceptHomeRef struct {
	Ref  string `json:"ref"`
	From string `json:"from"`
	To   string `json:"to,omitempty"`
	Gone bool   `json:"gone,omitempty"`
}

// RefBack is a ref that an open would move from From to a commit that does not descend from it, or with an empty To would
// remove. Accept is the command that accepts this for a guarded ref. For one that goes, Last is the commit that the server
// saw last at the home, at SeenAt.
type RefBack struct {
	Name   string     `json:"name"`
	From   string     `json:"from"`
	To     string     `json:"to,omitempty"`
	Reason string     `json:"reason"`
	Accept string     `json:"accept,omitempty"`
	Last   string     `json:"last,omitempty"`
	SeenAt *time.Time `json:"seen_at,omitempty"`
}

// HomeOpenCheck is the answer of a check before an open that no guarded ref stops. Refs are refs without a guard that go
// back or away, at most 100, More counts the others, and Left counts the ones that the check had no time to compare.
type HomeOpenCheck struct {
	Refs []RefBack `json:"refs"`
	More int       `json:"more"`
	Left int       `json:"left"`
}

// HomeState is the answer of GET /v1/repos/{path}/home-state: what the server that answers knows of the home of the
// repository. Known is false when the server does not have the repository.
type HomeState struct {
	// Server is the public URL of the server that answers, and empty when it has none.
	Server string `json:"server"`
	Known  bool   `json:"known"`
	// Home is the name of the server that owns the refs, and empty when it is the server that answers. HomeID changes with
	// each change of the home.
	Home   string `json:"home,omitempty"`
	HomeID string `json:"home_id,omitempty"`
	// Opening means that the closed copy at Home did not open yet, so nobody writes the repository.
	Opening bool `json:"opening,omitempty"`
	// Move is a move that started here and did not switch or close.
	Move *HomeMove `json:"move,omitempty"`
	// PeerURL is the URL at which this server reaches Home, or without one the home of Move. It is empty when the server
	// has no entry for that name.
	PeerURL string `json:"peer_url,omitempty"`
	// Held means that a hold of Move refuses writes now.
	Held bool `json:"held,omitempty"`
	// Replaced means that the last open here replaced refs, which GET /v1/repos/{path}/replaced-refs lists.
	Replaced bool `json:"replaced,omitempty"`
}

// ReplacedRefs is one page of GET /v1/repos/{path}/replaced-refs: what the last open of the repository replaced. It is
// empty when no open did. Cursor is empty on the last page.
type ReplacedRefs struct {
	Refs   []ReplacedRef `json:"refs"`
	Cursor string        `json:"cursor"`
}

// ReplacedRef is one ref of ReplacedRefs. Kind is stored for a ref that the server had, accepted for a commit that it
// accepted from the home, and tip for the last one that it saw there. Commit is empty for a ref that an operator accepted
// as gone. At is the time of the open, and for a tip the time when the server saw it.
type ReplacedRef struct {
	Kind   string    `json:"kind"`
	Name   string    `json:"name"`
	Commit string    `json:"commit"`
	At     time.Time `json:"at"`
}

// CheckHomeMove is the body of POST /v1/repos/{path}/home-move/check, for the guards of the switch.
type CheckHomeMove struct {
	Guards          HomeGuards `json:"guards"`
	WithoutUpstream bool       `json:"without_upstream,omitempty"`
}

// StartHomeMove is the body of PUT /v1/repos/{path}/home-move, which starts the move of a repository of this server, or
// finds the one that is there: to the new home Home, or back to the server of the key Kid. It has one of the two.
// Closed says that Home has a closed copy of the repository, from an earlier time as its home.
type StartHomeMove struct {
	Home   string `json:"home,omitempty"`
	Kid    string `json:"kid,omitempty"`
	Closed bool   `json:"closed,omitempty"`
}

// ClosedCopy names a closed copy of a repository at another server: the ID of the time since it closed, and the key of
// the server that answers, which it is closed towards.
type ClosedCopy struct {
	HomeID string `json:"home_id"`
	Kid    string `json:"kid"`
}

// PermitHomeOpen is the body of PUT /v1/repos/{path}/home-move/permit at a closed copy: for Seconds, at most 3,600, the
// server of the key Kid can send objects and open the copy again. 0 ends the permit.
type PermitHomeOpen struct {
	Kid     string `json:"kid"`
	HomeID  string `json:"home_id"`
	Seconds int    `json:"seconds"`
}

// ProveHomeCopy is the body of POST /v1/vcs/home/prove, which only the key of another server can send: Commits are the
// ones that the closed copy must hold with all that they reach.
type ProveHomeCopy struct {
	HomeID  string   `json:"home_id"`
	Commits []string `json:"commits"`
}

// HomeCopyProof is what a closed copy has proven. Left counts the commits that are not proven yet. Lacks are some of
// these that the copy does not hold, and Broken is the first hole below the ones that it holds. Proven are commits from
// which a push that repairs this can start. With neither of the two the proof goes on, and the caller asks again.
type HomeCopyProof struct {
	Left   int             `json:"left"`
	Proven []string        `json:"proven"`
	Lacks  []string        `json:"lacks,omitempty"`
	Broken *HomeCopyBroken `json:"broken,omitempty"`
}

// HomeCopyBroken names an object that Commit reaches and the copy lacks, or with Malformed one that is not what its name
// says there.
type HomeCopyBroken struct {
	Commit    string `json:"commit"`
	Object    string `json:"object"`
	Malformed bool   `json:"malformed,omitempty"`
}

// OpenHomeCopy is the body of POST /v1/vcs/home/open, which only the key of another server can send. It makes the closed
// copy with the ID HomeID the home of the repository again, with Refs and Rules, and NextID becomes its ID. Guards are the
// ones that the caller gets. Check only says whether an open would pass now, with a HomeOpenCheck.
type OpenHomeCopy struct {
	HomeID     string     `json:"home_id"`
	NextID     string     `json:"next_id"`
	Refs       []Ref      `json:"refs"`
	Rules      RefRules   `json:"rules"`
	Guards     HomeGuards `json:"guards"`
	Generation int64      `json:"generation"`
	Check      bool       `json:"check,omitempty"`
}

// HomeMove is a move that has not switched yet. HoldUntil is the end of its last hold, also when that is over.
// Kid is the key of the server that takes the repository back, in a move back. Closed is the closed copy at Home that the
// move opens again.
type HomeMove struct {
	Home      string      `json:"home"`
	Kid       string      `json:"kid,omitempty"`
	Closed    *ClosedCopy `json:"closed,omitempty"`
	StartedAt time.Time   `json:"started_at"`
	HoldUntil *time.Time  `json:"hold_until,omitempty"`
}

// PassHomeMove is the body of POST /v1/repos/{path}/home-move/pass. WithoutUpstream leaves the upstream tips out, which
// refuse the pass otherwise.
type PassHomeMove struct {
	WithoutUpstream bool `json:"without_upstream,omitempty"`
}

// HomeMovePass is what one pass did. Refs counts the refs that the home must have, Set and Removed the ones that the
// pass changed there. Complete means that the home had the refs of the start of the pass. Else the caller sends the
// pass again; Pushing is then the commit that is on its way, if any.
type HomeMovePass struct {
	Refs     int    `json:"refs"`
	Set      int    `json:"set"`
	Removed  int    `json:"removed"`
	Complete bool   `json:"complete"`
	Pushing  string `json:"pushing,omitempty"`
}

// HoldHomeMove is the body of PUT /v1/repos/{path}/home-move/hold: the run Token holds the writes of the repository for
// Seconds, at most 60, and 0 ends its hold.
type HoldHomeMove struct {
	Token   string `json:"token"`
	Seconds int    `json:"seconds"`
}

// RefRules are the protected and the fixed refs of a repository.
type RefRules struct {
	Protected []string `json:"protected"`
	Fixed     []string `json:"fixed"`
}

// SwitchHomeMove is the body of POST /v1/repos/{path}/home-move/switch. Rules are the ones that the caller set at Home.
type SwitchHomeMove struct {
	Home            string     `json:"home"`
	Token           string     `json:"token"`
	Rules           RefRules   `json:"rules"`
	Guards          HomeGuards `json:"guards"`
	WithoutUpstream bool       `json:"without_upstream,omitempty"`
}

// AbandonedHomeMove is the answer of DELETE /v1/repos/{path}/home-move. Left are the refs of the move that can be at
// Home still.
type AbandonedHomeMove struct {
	Home string   `json:"home"`
	Left []string `json:"left"`
}

// HomeReturnPass is the answer of POST /v1/repos/{path}/home-return/pass. Refs counts the refs at the home, and Proven the
// ones whose commit this server holds with all that it reaches. Complete means that all are proven. Else the work goes
// on, and the caller sends the pass again.
type HomeReturnPass struct {
	Refs     int  `json:"refs"`
	Proven   int  `json:"proven"`
	Complete bool `json:"complete"`
}

// HomeReturn is the answer of GET /v1/repos/{path}/home-return. Kid is the key of this server at Home, and Closed means that
// Home is closed towards it, so only the open is left. Rules are the ref rules that this server had when the home moved;
// an open replaces them with the ones of Home.
type HomeReturn struct {
	Home   string   `json:"home"`
	Kid    string   `json:"kid"`
	Closed bool     `json:"closed"`
	Rules  RefRules `json:"rules"`
}

// CloseHomeReturn is the body of POST /v1/repos/{path}/home-return/close. Token is the run that holds the move back at the
// home.
type CloseHomeReturn struct {
	Token string `json:"token"`
}

// CloseHome is the body of POST /v1/vcs/home/close, which only the key of another server can send. Refs are all refs of
// the repository.
type CloseHome struct {
	Token string `json:"token"`
	Refs  []Ref  `json:"refs"`
}

// LastHome is the answer of GET /v1/vcs/home/last: what a closed repository holds until it opens again. Generation is at least each
// generation that the server gave, and HomeID names the time since the repository closed.
type LastHome struct {
	HomeID     string   `json:"home_id"`
	Refs       []Ref    `json:"refs"`
	Rules      RefRules `json:"rules"`
	Generation int64    `json:"generation"`
}

// RekeyHome is the body of PUT /v1/repos/{path}/home-move/key, which closes a closed repository towards the key Next in
// place of Kid.
type RekeyHome struct {
	Kid  string `json:"kid"`
	Next string `json:"next"`
}

// MoveReason is Details["reason"] of CodeHomeMoveRefused.
type MoveReason string

const (
	MoveHomeHere     MoveReason = "home_here"
	MoveHistoryLarge MoveReason = "history_too_large"
	MoveBadKey       MoveReason = "bad_key"
	MoveNone         MoveReason = "no_move"
	MoveNotClosed    MoveReason = "not_closed"
	MoveOtherKey     MoveReason = "other_key"
	MoveNotProven    MoveReason = "not_proven"
	MoveOtherHome    MoveReason = "other_home"
	MoveUnknownHome  MoveReason = "unknown_home"
	MoveHomeNotNew   MoveReason = "home_not_new"
	MoveForeignRef   MoveReason = "foreign_ref"
	MoveHomeRules    MoveReason = "home_rules"
	MoveUpstreamRefs MoveReason = "upstream_refs"
	MoveHoldLost     MoveReason = "hold_lost"
	MoveLandsOpen    MoveReason = "lands_open"
	MoveRefsMoved    MoveReason = "refs_moved"
	MoveTooManyRefs  MoveReason = "too_many_refs"
	MoveStepRuns     MoveReason = "step_runs"
	MoveStepLost     MoveReason = "step_lost"
	MoveOpening      MoveReason = "opening"
	MoveNoPermit     MoveReason = "no_permit"
	MoveCopyChanged  MoveReason = "copy_changed"
	MoveCopyBroken   MoveReason = "copy_broken"
	MoveRefGoesBack  MoveReason = "ref_goes_back"
	MoveHomeOlder    MoveReason = "home_older"
)

// DeleteRepoResponse is the 202 answer of DELETE /v1/repos/{path}: the delete is under way.
type DeleteRepoResponse struct {
	Path  string `json:"path"`
	State string `json:"state"`
}

// Repo is one repository of the store.
type Repo struct {
	Repo      string `json:"repo"`
	Path      string `json:"path"`
	Name      string `json:"name"`
	Owner     string `json:"owner"`
	CreatedAt string `json:"created_at"`
	// Home is the name of the server that owns the refs, and empty when it is the server that answers.
	Home string `json:"home,omitempty"`
	// Guards are nil for a repository of the server that answers, and for one that has none yet and so refuses reads
	// of its refs.
	Guards *HomeGuards `json:"guards,omitempty"`
	// Opening is the closed copy at Home that a move did not open yet. Nobody writes the repository until then. Only the
	// read of one repository has it.
	Opening *ClosedCopy `json:"opening,omitempty"`
}

type Repos struct {
	Repos  []Repo `json:"repos"`
	Cursor string `json:"cursor"`
}

// CreateUserTokenRequest is the body of POST /v1/tokens. Scope is read or write with at least one repository text in
// Repos, or admin with none. TTLSeconds is at most MaxUserTokenTTLSeconds; 0 or no value is that most.
type CreateUserTokenRequest struct {
	Principal  string   `json:"principal"`
	Scope      string   `json:"scope"`
	Repos      []string `json:"repos"`
	TTLSeconds int64    `json:"ttl_seconds"`
}

// CreateUserTokenResponse holds the token text. The service keeps only its hash and never shows the text again.
type CreateUserTokenResponse struct {
	Token     string    `json:"token"`
	UserToken UserToken `json:"user_token"`
}

// UserToken is the record of a per-user token. The times are RFC 3339, empty when unset.
type UserToken struct {
	ID        string   `json:"id"`
	Principal string   `json:"principal"`
	Scope     string   `json:"scope"`
	Repos     []string `json:"repos"`
	CreatedAt string   `json:"created_at"`
	ExpiresAt string   `json:"expires_at,omitempty"`
	RevokedAt string   `json:"revoked_at,omitempty"`
}

type UserTokens struct {
	Tokens []UserToken `json:"tokens"`
}

// MaxUserTokenTTLSeconds is the longest life of a per-user token, and the life of one that asks for none.
const MaxUserTokenTTLSeconds = 86400

// CreateKeyRequest is the body of POST /v1/keys. PublicKey is the raw ML-DSA-65 public key in standard base64. Class
// is enclave, file or server. Scopes hold read and write only, and Repos are repository texts. The service derives the kid.
type CreateKeyRequest struct {
	Principal string   `json:"principal"`
	PublicKey string   `json:"public_key"`
	Class     string   `json:"class"`
	Scopes    []string `json:"scopes"`
	Repos     []string `json:"repos"`
}

// CreateKeyResponse answers a registered key with its derived kid.
type CreateKeyResponse struct {
	Kid string `json:"kid"`
	Key Key    `json:"key"`
}

// KeyRepos is the body of PUT /v1/keys/{kid}/repos: the repository texts that replace the list of the key of another server.
type KeyRepos struct {
	Repos []string `json:"repos"`
}

// Key is the record of a registered key. The times are RFC 3339, empty when unset. PublicKey is empty for an agent key
// that was revoked before any device registered it.
type Key struct {
	Kid       string   `json:"kid"`
	Principal string   `json:"principal"`
	PublicKey string   `json:"public_key"`
	Class     string   `json:"class"`
	Scopes    []string `json:"scopes"`
	Repos     []string `json:"repos"`
	CreatedAt string   `json:"created_at"`
	RevokedAt string   `json:"revoked_at,omitempty"`
	// Node and ExpiresAt are set for a key of class "node" only. Its principal is the node too.
	Node      string `json:"node,omitempty"`
	ExpiresAt string `json:"expires_at,omitempty"`
}

// NodeKeyRequest is the body of POST /v1/node-keys: the request that the node signed, in base64, and its signature, both
// from nodekey.Sign.
type NodeKeyRequest struct {
	Request   string `json:"request"`
	Signature string `json:"signature"`
}

// NodeKey is the answer of POST /v1/node-keys. The key is live until ExpiresAt, in RFC 3339.
type NodeKey struct {
	Kid       string `json:"kid"`
	Node      string `json:"node"`
	ExpiresAt string `json:"expires_at"`
}

// BindRequest is the body of PUT /v1/workspaces/{id}/binding. Ticket is a grant with the scope bind.
type BindRequest struct {
	Ticket string `json:"ticket"`
}

// Binding is the answer of PUT /v1/workspaces/{id}/binding.
type Binding struct {
	Epoch     uint64 `json:"epoch"`
	Placement uint64 `json:"placement"`
	Node      string `json:"node"`
}

// Keys is the answer of GET /v1/keys.
type Keys struct {
	Keys []Key `json:"keys"`
}

// AuditEntry is one write in the audit trail. At is RFC 3339 with fractional seconds, in UTC. Device, Agent, Label and
// Class are empty when no registered key made the write.
type AuditEntry struct {
	ID        string `json:"id"`
	At        string `json:"at"`
	Route     string `json:"route"`
	Repo      string `json:"repo"`
	Ref       string `json:"ref"`
	Result    string `json:"result"`
	Principal string `json:"principal"`
	Device    string `json:"device"`
	Agent     string `json:"agent"`
	Label     string `json:"label"`
	Class     string `json:"class"`
	RequestID string `json:"request_id"`
}

// AuditFilter selects audit entries. An empty field matches every entry; Since is RFC 3339.
type AuditFilter struct{ Principal, Kid, Repo, Since string }

// AuditPage is the answer of GET /v1/audit: entries newest first, and the cursor of the next page, empty after the last.
type AuditPage struct {
	Entries []AuditEntry `json:"entries"`
	Cursor  string       `json:"cursor"`
}

// ClaimRequest is the body of PUT /v1/workspaces/{id}/claim.
// Creator is optional: the person that the workspace writes for, in the words of
// the caller. A repository with a home elsewhere never shows it to the home.
// Placement and Node are optional too: Placement numbers the pods that the
// caller makes for the workspace within Epoch, from 1, and Node, which needs a
// Placement, is the node of that pod.
type ClaimRequest struct {
	Epoch     uint64 `json:"epoch"`
	Placement uint64 `json:"placement,omitempty"`
	Node      string `json:"node,omitempty"`
	Owner     string `json:"owner"`
	Repo      string `json:"repo"`
	Creator   string `json:"creator,omitempty"`
}

// HomeActor is the answer of GET /v1/home-actors/{id}: who the home knows by
// the ID. It has a creator, or else the workspace that no claim named one for.
type HomeActor struct {
	ID        string `json:"id"`
	Home      string `json:"home"`
	Creator   string `json:"creator,omitempty"`
	Workspace string `json:"workspace,omitempty"`
}

// ClaimResponse returns the stored epoch, placement, node, op and snapshot of the workspace.
type ClaimResponse struct {
	Epoch     uint64 `json:"epoch"`
	Placement uint64 `json:"placement,omitempty"`
	Node      string `json:"node,omitempty"`
	Op        string `json:"op"`
	Snapshot  string `json:"snapshot"`
}

// FlushRequest is the body of POST /v1/workspaces/{id}/flush.
type FlushRequest struct {
	Epoch      uint64 `json:"epoch"`
	Generation int64  `json:"generation"`
	Prev       string `json:"prev"`
	Op         string `json:"op"`
	Snapshot   string `json:"snapshot"`
}

// ProtectedRefs is the body of PUT and GET of /v1/repos/{repo}/protected-refs
// and of /v1/repos/{repo}/fixed-refs. A pattern is a ref name, or a prefix that ends in "*".
type ProtectedRefs struct {
	Patterns []string `json:"patterns"`
}

// Event is one change of a ref. Its identity is Partition and Seq. Events of
// one ref share a partition, and Seq has no gap and follows commit order in a
// partition. No order holds across partitions. Old is empty for a create and
// New is empty for a delete. Generation is that of the ref after the change, or
// of the deleted ref. Kind is the scope of the grant that wrote the ref: node,
// write, merge or operator. Time is RFC 3339.
type Event struct {
	Partition  int    `json:"partition"`
	Seq        int64  `json:"seq"`
	Repo       string `json:"repo"`
	Ref        string `json:"ref"`
	Old        string `json:"old"`
	New        string `json:"new"`
	Generation int64  `json:"generation"`
	Kind       string `json:"kind"`
	Time       string `json:"time"`
	// Position is the position of New on the ref, absent when the write gave none.
	Position int64 `json:"position,omitempty"`
}

// LandRequest is the body of POST /v1/repos/{repo}/lands. Base..Head is a linear range of commits that the repository
// already stores. ID is optional: a repeat of an accepted ID returns the first result and never lands twice.
// ExpectTree is optional: when set, the land moves the ref only if the tree of the commit that Head becomes equals it.
type LandRequest struct {
	ID         string `json:"id,omitempty"`
	Ref        string `json:"ref"`
	Base       string `json:"base"`
	Head       string `json:"head"`
	ExpectTree string `json:"expect_tree,omitempty"`
}

// TrialChange is one change of a trial land. Base is required.
type TrialChange struct {
	Head string `json:"head"`
	Base string `json:"base"`
}

// TrialRequest is the body of POST /v1/repos/{repo}/lands:trial. Each change lands on the result of the one before,
// the first on Tip.
type TrialRequest struct {
	Tip     string        `json:"tip"`
	Changes []TrialChange `json:"changes"`
}

// TrialConflict names the paths that a change shares with what changed since its base.
type TrialConflict struct {
	Paths []string `json:"paths"`
}

// TrialItem is the result of one change of a trial land: Base, Tree, Tip and Commits when it landed, Conflict when it
// clashed, else Error. Tree is the root tree of Tip, and Commits maps the commits of the range to the new commits. A
// landed item always holds Commits, which is [] for a head that already descends from the running tip.
type TrialItem struct {
	Base     string         `json:"base,omitempty"`
	Tree     string         `json:"tree,omitempty"`
	Tip      string         `json:"tip,omitempty"`
	Commits  []LandedCommit `json:"commits,omitempty"`
	Conflict *TrialConflict `json:"conflict,omitempty"`
	Error    *Error         `json:"error,omitempty"`
}

// MarshalJSON writes Commits as [] and never drops it for an item that landed.
func (i TrialItem) MarshalJSON() ([]byte, error) {
	type plain TrialItem
	if i.Tip == "" {
		return json.Marshal(plain(i))
	}
	if i.Commits == nil {
		i.Commits = []LandedCommit{}
	}
	return json.Marshal(struct {
		plain
		Commits []LandedCommit `json:"commits"`
	}{plain(i), i.Commits})
}

// TrialResponse has one item for each change, in order.
type TrialResponse struct {
	Items []TrialItem `json:"items"`
}

// LandedCommit is a commit of the range and the commit that replaced it on the ref.
type LandedCommit struct {
	Old string `json:"old"`
	New string `json:"new"`
}

// LandResponse is the answer of a land that moved the ref, or found the head already at its tip. Tip is the commit of
// the head after the land, and Generation is the generation of the ref move that holds it. The ref can move on
// before the answer arrives. FastForward is set when the head already descended from the tip and the ref moved to it
// as it is, and Commits is then empty. Else Commits maps each commit of the range to its new commit, oldest first.
type LandResponse struct {
	ID          string         `json:"id"`
	Ref         string         `json:"ref"`
	Generation  int64          `json:"generation"`
	Tip         string         `json:"tip"`
	FastForward bool           `json:"fast_forward"`
	Commits     []LandedCommit `json:"commits"`
	// Positions is the first and last position of the commits that the land added to a numbered ref.
	Positions *Positions `json:"positions,omitempty"`
}

// Positions is a range of commit positions, first to last.
type Positions struct {
	First int64 `json:"first"`
	Last  int64 `json:"last"`
}

// BranchedFrom names the numbered ref and the position that a numbered ref was created at.
type BranchedFrom struct {
	Ref string `json:"ref"`
	N   int64  `json:"n"`
}

// PositionCommit is the answer of GET /v1/repos/{repo}/positions/{ref}/{n}.
type PositionCommit struct {
	SHA          string        `json:"sha"`
	BranchedFrom *BranchedFrom `json:"branched_from,omitempty"`
}

// CommitPosition is the answer of GET /v1/repos/{repo}/commits/{sha}/position.
type CommitPosition struct {
	N            int64         `json:"n"`
	BranchedFrom *BranchedFrom `json:"branched_from,omitempty"`
}

// Events is the answer of GET /v1/events. Cursor is opaque. A consumer passes it
// as the cursor of the next call, and gets the events after the last one here.
type Events struct {
	Events []Event `json:"events"`
	Cursor string  `json:"cursor"`
}

// CreateSubscriptionRequest is the body of POST /v1/subscriptions. Repo is empty
// for the events of every repo.
type CreateSubscriptionRequest struct {
	URL    string `json:"url"`
	Secret string `json:"secret"`
	Repo   string `json:"repo,omitempty"`
}

// PutSubscriptionRequest is the body of PUT /v1/subscriptions/{name}. A replace keeps the cursors.
type PutSubscriptionRequest = CreateSubscriptionRequest

// Subscription is a registered receiver. Cursor is an event cursor that holds
// the last event that it acknowledged in each partition. The secret is never returned.
type Subscription struct {
	ID        string `json:"id"`
	URL       string `json:"url"`
	Repo      string `json:"repo,omitempty"`
	Cursor    string `json:"cursor"`
	CreatedAt string `json:"created_at"`
}

type Subscriptions struct {
	Subscriptions []Subscription `json:"subscriptions"`
}

// Headers of an event delivery. Signature is "sha256=" and the lowercase hex
// HMAC-SHA256 of the request body under the secret of the subscription.
const (
	HeaderSignature = "X-Motte-Signature"
	HeaderPartition = "X-Motte-Partition"
	HeaderSequence  = "X-Motte-Sequence"
)

type SearchRequest struct {
	Commit     string   `json:"commit"`
	Pattern    string   `json:"pattern"`
	Regex      bool     `json:"regex"`
	IgnoreCase bool     `json:"ignore_case"`
	Path       string   `json:"path"`
	Exclude    []string `json:"exclude"`
	Limit      int      `json:"limit"`
}

type SearchLine struct {
	Number int      `json:"number"`
	Text   string   `json:"text"`
	Cut    bool     `json:"cut"`
	Ranges [][2]int `json:"ranges"`
}

type SearchFile struct {
	Path     string       `json:"path"`
	Blob     string       `json:"blob"`
	LinesCut bool         `json:"lines_cut"`
	Lines    []SearchLine `json:"lines"`
}

type SearchResponse struct {
	Commit    string       `json:"commit"`
	Tree      string       `json:"tree"`
	IndexTree string       `json:"index_tree"`
	Files     []SearchFile `json:"files"`
	Skipped   int          `json:"skipped"`
	Complete  bool         `json:"complete"`
	Reason    string       `json:"reason"`
}
