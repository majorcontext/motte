package client

import (
	"encoding/json"
	"errors"
	"fmt"

	"go.majorcontext.com/motte/api"
)

var (
	ErrNotFound           = errors.New("motte: not found")
	ErrPathNotFound       = errors.New("motte: path not found")
	ErrGenerationConflict = errors.New("motte: generation conflict")
	ErrClaimLost          = errors.New("motte: claim lost")
	ErrBoundElsewhere     = errors.New("motte: placement bound to another node")
	ErrNodeKeysOff        = errors.New("motte: the server takes no placement")
	ErrNotBound           = errors.New("motte: placement not bound")
	ErrTicketRefused      = errors.New("motte: ticket refused")
	ErrKeyRevoked         = errors.New("motte: key revoked")
	ErrNodeKeyLimit       = errors.New("motte: node has too many live keys")
	ErrObjectInvalid      = errors.New("motte: object invalid")
	ErrObjectTooLarge     = errors.New("motte: object too large")
	ErrRepoForbidden      = errors.New("motte: repository forbidden")
	ErrWorkspaceConflict  = errors.New("motte: workspace conflict")
	ErrWorkspaceDeleted   = errors.New("motte: workspace deleted")
	ErrRefProtected       = errors.New("motte: ref protected")
	ErrRefFixed           = errors.New("motte: ref fixed")
	ErrLayerIncomplete    = errors.New("motte: layer names a missing object")
	ErrLayerTimeout       = errors.New("motte: the layer request passed the time limit of the server; the row may exist")
	ErrLayerQuota         = errors.New("motte: layer is over the quota of the repository")
	ErrRepoDeleted        = errors.New("motte: repository deleted")
	ErrEventsPruned       = errors.New("motte: events pruned")
	ErrLandConflict       = errors.New("motte: land conflict")
	ErrLandStale          = errors.New("motte: land stale")
	ErrLandInvalid        = errors.New("motte: land invalid")
	ErrLandTimeout        = errors.New("motte: land timeout")
	ErrLandPending        = errors.New("motte: land pending")
	ErrLandAcknowledged   = errors.New("motte: land acknowledged")
	ErrNotFastForward     = errors.New("motte: ref move is not a fast-forward")
	ErrRangeTooLarge      = errors.New("motte: range too large")
	ErrPositionsPending   = errors.New("motte: positions are not written yet")
	ErrUnauthorized       = errors.New("motte: unauthorized")
	ErrInvalidBody        = errors.New("motte: invalid body")
	ErrBusy               = errors.New("motte: busy")
	ErrHomeElsewhere      = errors.New("motte: the home of the repository is another server")
	ErrHomeCopying        = errors.New("motte: the commit is on its way from the home of the repository")
	ErrHomePushing        = errors.New("motte: the commit is on its way to the home of the repository")
	ErrHomeUnavailable    = errors.New("motte: the home of the repository gave no answer")
	ErrHomeRefRewritten   = errors.New("motte: the home moved a guarded ref to a commit that does not descend from the accepted one")
	ErrHomeRefChanged     = errors.New("motte: the home moved a fixed ref")
	ErrHomeMoveRefused    = errors.New("motte: the move to the home is refused")
	ErrHistoryIncomplete  = errors.New("motte: history incomplete")
	ErrHistoryTooLarge    = errors.New("motte: history query too large")
	ErrHistoryTimeout     = errors.New("motte: history query timeout")
	ErrInternal           = errors.New("motte: internal error")
	ErrSmallFull          = errors.New("motte: small commit store full")
	ErrSmallRefused       = errors.New("motte: small commit refused")
	ErrSmallExpired       = errors.New("motte: small commit decision expired")
	ErrSmallEpoch         = errors.New("motte: small commit epoch is not the epoch of the grant")
	// ErrRedirect is the error of a 3xx answer. The client follows no redirect, so a grant never leaves the base URL.
	ErrRedirect = errors.New("motte: unexpected redirect")
	// ErrUnexpected is the error of a failure answer that carries no wire error body.
	ErrUnexpected = errors.New("motte: unexpected response")
)

var sentinels = map[api.Code]error{
	api.CodeNotFound:           ErrNotFound,
	api.CodePathNotFound:       ErrPathNotFound,
	api.CodeGenerationConflict: ErrGenerationConflict,
	api.CodeClaimLost:          ErrClaimLost,
	api.CodeBoundElsewhere:     ErrBoundElsewhere,
	api.CodeNodeKeysOff:        ErrNodeKeysOff,
	api.CodeNotBound:           ErrNotBound,
	api.CodeTicketRefused:      ErrTicketRefused,
	api.CodeKeyRevoked:         ErrKeyRevoked,
	api.CodeNodeKeyLimit:       ErrNodeKeyLimit,
	api.CodeObjectInvalid:      ErrObjectInvalid,
	api.CodeObjectTooLarge:     ErrObjectTooLarge,
	api.CodeRepoForbidden:      ErrRepoForbidden,
	api.CodeWorkspaceConflict:  ErrWorkspaceConflict,
	api.CodeWorkspaceDeleted:   ErrWorkspaceDeleted,
	api.CodeRefProtected:       ErrRefProtected,
	api.CodeRefFixed:           ErrRefFixed,
	api.CodeLayerIncomplete:    ErrLayerIncomplete,
	api.CodeLayerQuota:         ErrLayerQuota,
	api.CodeLayerTimeout:       ErrLayerTimeout,
	api.CodeRepoDeleted:        ErrRepoDeleted,
	api.CodeEventsPruned:       ErrEventsPruned,
	api.CodeLandConflict:       ErrLandConflict,
	api.CodeLandStale:          ErrLandStale,
	api.CodeLandInvalid:        ErrLandInvalid,
	api.CodeLandTimeout:        ErrLandTimeout,
	api.CodeLandPending:        ErrLandPending,
	api.CodeLandAcknowledged:   ErrLandAcknowledged,
	api.CodeNotFastForward:     ErrNotFastForward,
	api.CodePositionsPending:   ErrPositionsPending,
	api.CodeRangeTooLarge:      ErrRangeTooLarge,
	api.CodeUnauthorized:       ErrUnauthorized,
	api.CodeInvalidBody:        ErrInvalidBody,
	api.CodeBusy:               ErrBusy,
	api.CodeHomeElsewhere:      ErrHomeElsewhere,
	api.CodeHomeCopying:        ErrHomeCopying,
	api.CodeHomePushing:        ErrHomePushing,
	api.CodeHomeUnavailable:    ErrHomeUnavailable,
	api.CodeHomeRefRewritten:   ErrHomeRefRewritten,
	api.CodeHomeRefChanged:     ErrHomeRefChanged,
	api.CodeHomeMoveRefused:    ErrHomeMoveRefused,
	api.CodeHistoryIncomplete:  ErrHistoryIncomplete,
	api.CodeHistoryTooLarge:    ErrHistoryTooLarge,
	api.CodeHistoryTimeout:     ErrHistoryTimeout,
	api.CodeInternal:           ErrInternal,
	api.CodeSmallFull:          ErrSmallFull,
	api.CodeSmallRefused:       ErrSmallRefused,
	api.CodeSmallExpired:       ErrSmallExpired,
	api.CodeSmallEpoch:         ErrSmallEpoch,
}

// Error is a failure answer of the store. errors.Is matches the sentinel of its code.
type Error struct {
	Status  int
	Code    api.Code
	Message string
	Details map[string]any
	cause   error
}

func (e *Error) Error() string {
	if e.Code == "" {
		return fmt.Sprintf("motte: status %d", e.Status)
	}
	return fmt.Sprintf("motte: status %d: %s: %s", e.Status, e.Code, e.Message)
}

func (e *Error) Unwrap() error { return e.cause }

// RefsBack returns the guarded refs that an open would move back or remove, and how many more there are.
func (e *Error) RefsBack() (refs []api.RefBack, more int) {
	raw, _ := json.Marshal(e.Details)
	var d struct {
		Refs []api.RefBack `json:"refs"`
		More int           `json:"more"`
	}
	if e.Details["reason"] != string(api.MoveRefGoesBack) || json.Unmarshal(raw, &d) != nil {
		return nil, 0
	}
	return d.Refs, d.More
}

// CurrentRef returns the stored ref that a ref generation conflict carries.
func CurrentRef(err error) (api.Ref, bool) {
	var e *Error
	if !errors.As(err, &e) {
		return api.Ref{}, false
	}
	m, ok := e.Details["ref"].(map[string]any)
	if !ok {
		return api.Ref{}, false
	}
	name, _ := m["name"].(string)
	commit, _ := m["commit"].(string)
	gen, _ := m["generation"].(json.Number)
	n, err := gen.Int64()
	return api.Ref{Name: name, Commit: commit, Generation: n}, err == nil
}

// StaleTree returns the tree that a stale land would have made.
func StaleTree(err error) string {
	var e *Error
	if !errors.As(err, &e) || !errors.Is(err, ErrLandStale) {
		return ""
	}
	tree, _ := e.Details["tree"].(string)
	return tree
}

// ConflictPaths returns the paths that a land conflict names.
func ConflictPaths(err error) []string {
	var e *Error
	if !errors.As(err, &e) || !errors.Is(err, ErrLandConflict) {
		return nil
	}
	raw, _ := e.Details["paths"].([]any)
	paths := make([]string, 0, len(raw))
	for _, p := range raw {
		if s, ok := p.(string); ok {
			paths = append(paths, s)
		}
	}
	return paths
}
