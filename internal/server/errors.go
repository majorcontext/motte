package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"syscall"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/access"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/gitproto"
	"go.majorcontext.com/motte/internal/land"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const deltaDepthMessage = "a delta chain of the pack has more than 50 deltas; pack it again with a depth of at most 50"

// errMemoryBusy is the end of a wait for memory that passed Limits.MemoryWait.
var errMemoryBusy = errors.New("server: the request waited too long for memory")

const memoryBusyMessage = "the service had no memory for the request in time; try again"

// retryAfterBusy is the Retry-After of a vcs_busy answer, in seconds.
const retryAfterBusy = "1"

func (s *Server) writeError(w http.ResponseWriter, code api.Code, msg string, details map[string]any) {
	if details == nil {
		details = map[string]any{}
	}
	s.writeJSON(w, code.Status(), api.ErrorBody{Error: api.Error{Code: code, Message: msg, Details: details}})
}

func (s *Server) writeErr(w http.ResponseWriter, r *http.Request, err error) {
	var refConflict *meta.RefConflict
	var barred land.Invalid
	var opConflict *meta.OpHeadsConflict
	var markConflict *meta.HistoryMarkConflict
	var badRequest gitproto.RequestError
	var elsewhere *meta.HomeElsewhere
	var attack *gitpack.CollisionError
	var home *homeError
	var refused *homeRefRefused
	var lost *meta.HomeRefConflict
	var move *moveRefused
	switch {
	case clientCanceled(r, err):
		s.logger.InfoContext(r.Context(), "request canceled by the client", "route", r.Pattern)
		w.WriteHeader(statusClientClosed)
	case errors.As(err, &home):
		w.Header().Set("Retry-After", strconv.Itoa(int(homeRetry/time.Second)))
		s.writeError(w, home.code, home.Error(), home.details())
	case errors.As(err, &refused):
		s.writeError(w, refused.code(), refused.Error(), refused.details())
	case errors.As(err, &move):
		s.writeError(w, api.CodeHomeMoveRefused, move.Error(), move.details())
	case errors.As(err, &lost):
		s.writeError(w, api.CodeGenerationConflict, "the accepted commit of the ref is another one", map[string]any{"commit": lost.Current})
	case errors.Is(err, errLayerTimeout):
		s.writeError(w, api.CodeLayerTimeout, "the check of the layer passed the time limit", nil)
	case errors.Is(err, errLayerQuota):
		s.writeError(w, api.CodeLayerQuota, "the repository holds the most layer bytes that it may", nil)
	case errors.Is(err, errLayerIncomplete):
		s.writeError(w, api.CodeLayerIncomplete, "the tree names an object that the store lacks", nil)
	case errors.Is(err, errChunksMissing):
		s.writeError(w, api.CodeLayerIncomplete, "a chunk of the layer is not stored; store it again", nil)
	case errors.Is(err, store.ErrNotFound), errors.Is(err, meta.ErrNotFound):
		s.writeError(w, api.CodeNotFound, "not found", nil)
	case errors.As(err, &elsewhere):
		s.writeError(w, api.CodeHomeElsewhere, elsewhereMessage(elsewhere), map[string]any{"home": elsewhere.Home})
	case errors.Is(err, meta.ErrHomeOpening):
		refusal := &moveRefused{reason: api.MoveOpening}
		s.writeError(w, api.CodeHomeMoveRefused, refusal.Error(), refusal.details())
	case errors.Is(err, meta.ErrHomeClosed):
		s.writeError(w, api.CodeHomeElsewhere, "another server took the repository back: this copy is closed and takes no guards", nil)
	case errors.Is(err, meta.ErrLandPending):
		s.writeError(w, api.CodeLandPending, "the land has no result yet", nil)
	case errors.Is(err, store.ErrNoPath):
		s.writeError(w, api.CodePathNotFound, "the commit has no file at the path", nil)
	case errors.Is(err, store.ErrDuplicateName):
		s.writeError(w, api.CodeObjectInvalid, "a tree names an entry twice", nil)
	case errors.Is(err, store.ErrDeltaDepth):
		s.writeError(w, api.CodeObjectInvalid, deltaDepthMessage, map[string]any{"reason": "delta_depth", "max": gitpack.MaxImportDepth})
	case errors.As(err, &attack):
		s.writeError(w, api.CodeObjectInvalid, attack.Error(), map[string]any{"reason": "sha1_collision", "object": attack.Name.String()})
	case errors.Is(err, store.ErrInvalid):
		s.writeError(w, api.CodeObjectInvalid, "invalid object name or content", nil)
	case errors.Is(err, store.ErrTooLarge), errors.Is(err, gitproto.ErrTooLarge):
		s.writeError(w, api.CodeObjectTooLarge, "object too large", nil)
	case errors.Is(err, store.ErrHistoryBusy):
		w.Header().Set("Retry-After", retryAfterBusy)
		s.writeError(w, api.CodeBusy, "too many history pack builds at once; read the objects one at a time or try again", nil)
	case errors.Is(err, store.ErrLacksParent):
		s.writeError(w, api.CodeHistoryIncomplete, "the repository lacks a parent of a commit of the pack, or the target of a tag", nil)
	case errors.Is(err, errHistoryIncomplete):
		s.writeError(w, api.CodeHistoryIncomplete, "the repository lacks a commit or a tree that the answer needs", nil)
	case errors.Is(err, errHistoryTooLarge):
		s.writeError(w, api.CodeHistoryTooLarge, "the request needs more work than a history request may do", nil)
	case errors.Is(err, errHistoryTimeout):
		s.writeError(w, api.CodeHistoryTimeout, "the request passed the time limit of a history request", nil)
	case errors.Is(err, errMemoryBusy):
		w.Header().Set("Retry-After", retryAfterBusy)
		s.writeError(w, api.CodeBusy, memoryBusyMessage, nil)
	case errors.Is(err, store.ErrBusy):
		w.Header().Set("Retry-After", retryAfterBusy)
		s.writeError(w, api.CodeBusy, "the repository has too many writes at once; try again", nil)
	case errors.Is(err, access.ErrUnavailable):
		w.Header().Set("Retry-After", retryAfterBusy)
		s.writeError(w, api.CodeBusy, "the server cannot check the credential now; try again", nil)
	case errors.Is(err, meta.ErrMoving):
		w.Header().Set("Retry-After", retryAfterBusy)
		s.writeError(w, api.CodeBusy, movingMessage, nil)
	case errors.Is(err, meta.ErrHomeChanged):
		w.Header().Set("Retry-After", retryAfterBusy)
		s.writeError(w, api.CodeBusy, "the home of the repository changed during the request; try again", nil)
	case errors.Is(err, meta.ErrMarkOver):
		w.Header().Set("Retry-After", retryAfterBusy)
		s.writeError(w, api.CodeBusy, "an accepted commit or a guard of the repository changed during the request; try again", nil)
	case errors.Is(err, errIDDeleted):
		s.writeError(w, api.CodeRepoDeleted, "the repository id was used by a repository that is deleted", nil)
	case errors.Is(err, errRepoDiffers):
		s.writeError(w, api.CodeGenerationConflict, "the repository at the path has another name, owner or home", nil)
	case errors.Is(err, smallstore.ErrFull):
		w.Header().Set("Retry-After", retryAfterBusy)
		s.writeError(w, api.CodeSmallFull, "the small commit quota is full", nil)
	case errors.Is(err, smallstore.ErrRefused):
		s.writeError(w, api.CodeSmallRefused, "the request id belongs to another command", nil)
	case errors.Is(err, smallstore.ErrExpired):
		s.writeError(w, api.CodeSmallExpired, "the decision of the request id expired", nil)
	case errors.Is(err, errSmallEpoch):
		s.writeError(w, api.CodeSmallEpoch, "the epoch of the small commit is not the epoch of the grant", nil)
	case errors.Is(err, smallstore.ErrTooLarge):
		s.writeError(w, api.CodeObjectTooLarge, "the small commit is too large", nil)
	case errors.Is(err, smallstore.ErrInvalid):
		s.writeError(w, api.CodeObjectInvalid, "the small commit is not valid", nil)
	case errors.Is(err, meta.ErrClaimLost):
		s.writeError(w, api.CodeClaimLost, "the claim is not the live one", nil)
	case errors.Is(err, meta.ErrBoundElsewhere):
		s.writeError(w, api.CodeBoundElsewhere, "another node has the placement", nil)
	case errors.Is(err, meta.ErrNotBound):
		s.writeError(w, api.CodeNotBound, "the placement has no node", nil)
	case errors.Is(err, errTicket):
		s.writeError(w, api.CodeTicketRefused, "the ticket is not valid for the placement", nil)
	case errors.Is(err, meta.ErrKeyRevoked):
		s.writeError(w, api.CodeKeyRevoked, "the key was revoked or belongs to another node", nil)
	case errors.Is(err, meta.ErrNodeKeyLimit):
		s.writeError(w, api.CodeNodeKeyLimit, "the node has the most live keys that it may", nil)
	case errors.Is(err, errNodeKeysOff):
		s.writeError(w, api.CodeNodeKeysOff, "the server takes no placement", nil)
	case errors.Is(err, meta.ErrGone):
		s.writeError(w, api.CodeWorkspaceDeleted, "the workspace is deleted", nil)
	case errors.Is(err, meta.ErrWorkspaceConflict):
		s.writeError(w, api.CodeWorkspaceConflict, "the workspace has another owner or repository", nil)
	case errors.Is(err, errForbidden):
		s.writeError(w, api.CodeRepoForbidden, "the repository is not readable", nil)
	case errors.Is(err, errRefNotGranted):
		s.writeError(w, api.CodeRepoForbidden, "the grant does not name the ref", nil)
	case errors.Is(err, errWrongScope):
		s.writeError(w, api.CodeRepoForbidden, "the scope of the grant does not allow this call", nil)
	case errors.Is(err, errNotWritable):
		s.writeError(w, api.CodeRepoForbidden, "the grant does not allow writes", nil)
	case errors.Is(err, errMissingObject):
		s.writeError(w, api.CodeNotFound, "an object of the range is missing: the repository does not store the new commits", nil)
	case errors.Is(err, errRangeTooLarge):
		s.writeError(w, api.CodeRangeTooLarge, "the write adds more commits or changes than one ref write can", nil)
	case errors.As(err, &barred):
		s.writeError(w, api.CodeObjectInvalid, string(barred), nil)
	case errors.Is(err, errMarkBehind):
		s.writeError(w, api.CodeNotFastForward, "the history mark moves only to a commit that the store proves to descend from it", nil)
	case errors.Is(err, errUpstreamBehind):
		s.writeError(w, api.CodeNotFastForward, "the upstream tip moves only to a commit that the store proves to descend from it", nil)
	case errors.Is(err, errHomeNotForward):
		s.writeError(w, api.CodeNotFastForward, "the ref is guarded as forward: the server does not prove that the new commit descends from the accepted one", nil)
	case errors.Is(err, errNotFastForward):
		s.writeError(w, api.CodeNotFastForward, "a numbered ref moves only along one-parent commits from its tip, and is not deleted", nil)
	case errors.Is(err, errPositionsPending):
		s.writeError(w, api.CodePositionsPending, "the positions of the ref are not written yet", nil)
	case errors.Is(err, meta.ErrRefFixed):
		s.writeError(w, api.CodeRefFixed, fixedMessage, nil)
	case errors.Is(err, errProtected):
		s.writeError(w, api.CodeRefProtected, "the ref is protected", nil)
	case errors.Is(err, meta.ErrEventsPruned):
		s.writeError(w, api.CodeEventsPruned, "retention removed events after that sequence", nil)
	case errors.Is(err, errUnauthorized):
		s.writeError(w, api.CodeUnauthorized, "grant not accepted", nil)
	case errors.Is(err, meta.ErrGrantEnded):
		s.writeError(w, api.CodeUnauthorized, "the grant ended before the change, so nothing changed; send it again with a new grant", nil)
	case errors.As(err, &badRequest):
		s.writeError(w, api.CodeInvalidBody, badRequest.Error(), nil)
	case errors.Is(err, errBodyLate):
		w.Header().Set("Connection", "close")
		s.writeError(w, api.CodeInvalidBody, "the request body did not arrive in time", nil)
	case errors.Is(err, errBody):
		s.writeError(w, api.CodeInvalidBody, "request body is not valid", nil)
	case errors.As(err, &refConflict):
		var d map[string]any
		if refConflict.Current != nil {
			d = map[string]any{"ref": refView(*refConflict.Current)}
		}
		s.writeError(w, api.CodeGenerationConflict, "ref generation conflict", d)
	case errors.As(err, &markConflict):
		s.writeError(w, api.CodeGenerationConflict, "history mark conflict", map[string]any{"mark": api.HistoryMark(markConflict.Current)})
	case errors.As(err, &opConflict):
		s.writeError(w, api.CodeGenerationConflict, "op heads generation conflict", nil)
	default:
		s.logger.ErrorContext(r.Context(), "request failed", "route", r.Pattern, "error", logSafe(err))
		s.writeError(w, api.CodeInternal, "internal error", nil)
	}
}

const movingMessage = "the repository is moving to another home and takes no ref write for up to a minute; try again"

const fixedMessage = "the ref is fixed: it can be created, and never moved or deleted"

func elsewhereMessage(e *meta.HomeElsewhere) string {
	return fmt.Sprintf("the home of the repository is the server %q: use its refs, lands and git routes on that server", e.Home)
}

func (s *Server) streamError(r *http.Request, err error) api.Error {
	switch {
	case errors.Is(err, store.ErrNotFound):
		return api.Error{Code: api.CodeNotFound, Message: "not found"}
	case errors.Is(err, errHistoryIncomplete):
		return api.Error{Code: api.CodeHistoryIncomplete, Message: "the repository lacks an object that the commit reaches"}
	case errors.Is(err, store.ErrDuplicateName):
		return api.Error{Code: api.CodeObjectInvalid, Message: "a tree names an entry twice"}
	case errors.Is(err, store.ErrDeltaDepth):
		return api.Error{Code: api.CodeObjectInvalid, Message: deltaDepthMessage}
	case errors.Is(err, store.ErrInvalid):
		return api.Error{Code: api.CodeObjectInvalid, Message: "invalid object name or content"}
	case errors.Is(err, store.ErrTooLarge):
		return api.Error{Code: api.CodeObjectTooLarge, Message: "object too large"}
	case errors.Is(err, errMemoryBusy):
		return api.Error{Code: api.CodeBusy, Message: memoryBusyMessage}
	}
	s.logger.ErrorContext(r.Context(), "request failed", "route", r.Pattern, "error", logSafe(err))
	return api.Error{Code: api.CodeInternal, Message: "internal error"}
}

// statusClientClosed is the status that a proxy records for a client that closed its request before the answer.
const statusClientClosed = 499

// clientCanceled reports whether err is the end of a request that its client abandoned: the request context is
// canceled, and the error is the cancel itself or the write to the closed connection that follows it. An error of any
// other context, or of a client that is still there, is a failure of the service.
func clientCanceled(r *http.Request, err error) bool {
	if r.Context().Err() == nil {
		return false
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, errBody) || errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, net.ErrClosed)
}

var (
	errHomeNotForward = errors.New("server: a push moves a forward ref back")
	errForbidden      = errors.New("server: repository forbidden")
	errBody           = errors.New("server: invalid body")
	errBodyLate       = errors.New("server: the body did not arrive in time")
	errUnauthorized   = errors.New("server: grant not accepted")
	errRefNotGranted  = errors.New("server: ref not in the grant")
	errWrongScope     = errors.New("server: grant scope refused")
	errNotWritable    = errors.New("server: grant cannot write")
	errProtected      = errors.New("server: ref protected")
)

// knownCauses are the sentinel errors whose names a log line may hold: each is a fixed string that carries no data.
var knownCauses = []struct {
	err  error
	name string
}{
	{context.Canceled, "context canceled"},
	{context.DeadlineExceeded, "deadline exceeded"},
	{io.EOF, "EOF"},
	{io.ErrUnexpectedEOF, "unexpected EOF"},
	{net.ErrClosed, "connection closed"},
	{errReceiverAddress, "the address of the receiver is not public, and MOTTE_EVENT_ALLOW does not allow it"},
}

// logSafe names an error by its type chain and its innermost cause, which a log line may hold. The message of a
// wrapper can carry a path or a URL, so it stays out, and so does the text of a cause that code built from data. The
// name of a known sentinel cause stays in.
func logSafe(err error) string {
	root := err
	for u := errors.Unwrap(root); u != nil; u = errors.Unwrap(u) {
		root = u
	}
	if _, ok := root.(syscall.Errno); ok {
		return fmt.Sprintf("%T: %v", err, root)
	}
	var sql interface{ SQLState() string }
	if errors.As(err, &sql) {
		return fmt.Sprintf("%T: %T: SQLSTATE %s", err, root, sql.SQLState())
	}
	for _, k := range knownCauses {
		if errors.Is(err, k.err) {
			return fmt.Sprintf("%T: %T: %s", err, root, k.name)
		}
	}
	return fmt.Sprintf("%T: %T", err, root)
}

// authError maps the failure of a node grant check: an unknown or deleted workspace is an unaccepted grant.
func authError(err error) error {
	switch {
	case errors.Is(err, meta.ErrNotFound), errors.Is(err, meta.ErrGone):
		return errUnauthorized
	case errors.Is(err, meta.ErrWrongRepo):
		return errForbidden
	}
	return err
}

// ownerError is the claim check of a stored repository: a missing row or another owner is forbidden.
func ownerError(row meta.Repo, err error, owner string) error {
	if errors.Is(err, meta.ErrNotFound) || err == nil && row.Owner != owner {
		return errForbidden
	}
	return err
}

// errRepoDiffers is the answer to a create at a path whose repository has other values.
var errRepoDiffers = errors.New("server: repository differs")

// errIDDeleted is the answer to a create whose id names a deleted repository.
var errIDDeleted = errors.New("server: repository deleted")

// errClaimLost is the answer to a claim below the stored epoch.
var errClaimLost = meta.ErrClaimLost
