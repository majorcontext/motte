package server

import (
	"errors"
	"net/http"
	"slices"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/meta"
)

// closeBodyMax bounds the list of all refs of a repository in a close.
const closeBodyMax = 32 << 20

func (s *Server) registerHomeClose(mux *http.ServeMux) {
	s.handle(mux, "PUT /v1/repos/{path}/home-move/key", s.rekeyHome, grant.ScopeOperator)
	s.handle(mux, "POST /v1/vcs/home/close", s.closeHome)
	s.handle(mux, "GET /v1/vcs/home/last", s.lastHome)
}

// returnKey is the live key kid of another server that can take repo back.
func (s *Server) returnKey(r *http.Request, kid, repo string) (meta.Key, error) {
	keys, err := s.index.Keys(r.Context())
	if err != nil {
		return meta.Key{}, err
	}
	for _, k := range keys {
		if k.Kid == kid && k.Class == meta.KeyServer && k.RevokedAt.IsZero() && slices.Contains(k.Repos, repo) &&
			slices.Contains(k.Scopes, string(grant.ScopeRead)) && slices.Contains(k.Scopes, string(grant.ScopeWrite)) {
			return k, nil
		}
	}
	return meta.Key{}, &moveRefused{reason: api.MoveBadKey}
}

// closeHome takes the key from the grant and no name from the request, so a server closes a repository only towards
// itself, and only when an operator here started the move back to it.
func (s *Server) closeHome(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.CloseHome
	if err := s.decodeBody(w, r, closeBodyMax, &req); err != nil {
		return err
	}
	if !moveToken.MatchString(req.Token) || c.actor == nil {
		return errBody
	}
	refs := make([]meta.Ref, len(req.Refs))
	for i, ref := range req.Refs {
		if !refname.Valid(ref.Name) || !lowerHex(ref.Commit, 40, 40) {
			return errBody
		}
		refs[i] = meta.Ref{Name: ref.Name, Commit: ref.Commit, Generation: ref.Generation}
	}
	repo := c.repo.String()
	row, err := s.index.Repo(r.Context(), c.repo.Path)
	if err == nil {
		err = s.index.CloseHome(r.Context(), meta.HomeClose{Repo: repo, HomeID: row.HomeID, Kid: c.claims.Kid, Token: req.Token, Refs: refs},
			meta.RepoAudit(meta.HomeMoveRoute, meta.HomeClosed, repo, "", *c.actor))
	}
	if errors.Is(err, meta.ErrNotFound) {
		return &moveRefused{reason: api.MoveNone}
	}
	if errors.Is(err, meta.ErrMoveDiffers) {
		return &moveRefused{reason: api.MoveOtherKey}
	}
	if err != nil {
		return asMoveRefused(err)
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// notClosed is the refusal of a read or a change that only a closed repository has.
func notClosed(err error) error {
	if errors.Is(err, meta.ErrHomeHere) {
		return &moveRefused{reason: api.MoveNotClosed}
	}
	return asMoveRefused(err)
}

func rulesView(r meta.RefRules) api.RefRules {
	return api.RefRules{Protected: append([]string{}, r.Protected...), Fixed: append([]string{}, r.Fixed...)}
}

func (s *Server) lastHome(w http.ResponseWriter, r *http.Request, c call) error {
	last, err := s.index.ClosedHome(r.Context(), c.repo.String(), c.claims.Kid)
	if err != nil {
		return notClosed(err)
	}
	out := api.LastHome{HomeID: last.HomeID, Refs: make([]api.Ref, len(last.Refs)), Generation: last.Generation,
		Rules: rulesView(last.Rules)}
	for i, ref := range last.Refs {
		out.Refs[i] = refView(ref)
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

// closedRefs are the last refs of a closed repository, for the server that took it back: it reads them until it opens.
// Without one err stays.
func (s *Server) closedRefs(r *http.Request, c call, err error) ([]api.Ref, error) {
	var elsewhere *meta.HomeElsewhere
	if !c.fromServer() || !errors.As(err, &elsewhere) {
		return nil, err
	}
	last, lastErr := s.index.ClosedHome(r.Context(), c.repo.String(), c.claims.Kid)
	if errors.Is(lastErr, meta.ErrClosedToOther) || errors.Is(lastErr, meta.ErrHomeHere) {
		return nil, err
	}
	if lastErr != nil {
		return nil, lastErr
	}
	refs := make([]api.Ref, len(last.Refs))
	for i, ref := range last.Refs {
		refs[i] = refView(ref)
		refs[i].Closed = true
	}
	return refs, nil
}

// writeRefOf answers with the ref of refs that has the name. details are the ones of the answer without it.
func (s *Server) writeRefOf(w http.ResponseWriter, refs []api.Ref, name string, details map[string]any) error {
	for _, ref := range refs {
		if ref.Name == name {
			s.writeJSON(w, http.StatusOK, ref)
			return nil
		}
	}
	s.writeError(w, api.CodeNotFound, "not found", details)
	return nil
}

// rekeyHome needs a key of the server that has the name of the home, because this server cannot see whether the one of
// the old key opened already.
func (s *Server) rekeyHome(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.RekeyHome
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	path := r.PathValue("path")
	if !repoPath.MatchString(path) || req.Kid == "" || req.Kid == req.Next {
		return errBody
	}
	row, err := s.index.Repo(r.Context(), path)
	if err != nil {
		return err
	}
	repo := repos.Text(path)
	next, err := s.returnKey(r, req.Next, repo)
	if err != nil {
		return err
	}
	err = s.index.RekeyClosed(r.Context(), meta.HomeRekey{Repo: repo, Home: next.Principal, HomeID: row.HomeID, Kid: req.Kid, Next: req.Next},
		meta.RepoAudit(meta.HomeMoveRoute, meta.HomeRekeyed+" "+req.Kid+" "+req.Next, repo, "", operatorActor(c)))
	var other *meta.HomeElsewhere
	if errors.As(err, &other) {
		return &moveRefused{reason: api.MoveBadKey, home: other.Home}
	}
	if err != nil {
		return notClosed(err)
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
