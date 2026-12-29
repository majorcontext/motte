package server

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/signing"
)

const (
	keyReposMax  = 64
	deviceKidTag = "dk_"
)

// registerKeys serves the key registry and the audit trail. Only a signed operator grant reaches them: no registered
// key enrolls or revokes a key.
func (s *Server) registerKeys(mux *http.ServeMux) {
	s.handle(mux, "POST /v1/keys", s.createKey, grant.ScopeOperator)
	s.handle(mux, "GET /v1/keys", s.listKeys, grant.ScopeOperator)
	s.handle(mux, "PUT /v1/keys/{kid}/repos", s.setKeyRepos, grant.ScopeOperator)
	s.handle(mux, "DELETE /v1/keys/{kid}", s.revokeKey, grant.ScopeOperator)
	s.handle(mux, "GET /v1/audit", s.listAudit, grant.ScopeOperator)
}

func keyView(k meta.Key) api.Key {
	at := func(v time.Time) string {
		if v.IsZero() {
			return ""
		}
		return v.UTC().Format(time.RFC3339)
	}
	node := ""
	if k.Class == meta.KeyNode {
		node = k.Principal
	}
	return api.Key{Node: node, Kid: k.Kid, Principal: k.Principal, PublicKey: base64.StdEncoding.EncodeToString(k.Public), Class: string(k.Class),
		Scopes: append([]string{}, k.Scopes...), Repos: append([]string{}, k.Repos...), CreatedAt: at(k.CreatedAt), RevokedAt: at(k.RevokedAt), ExpiresAt: at(k.ExpiresAt)}
}

func (s *Server) createKey(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.CreateKeyRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	raw, err := base64.StdEncoding.DecodeString(req.PublicKey)
	if err != nil {
		return errBody
	}
	pub, err := signing.ParsePublicRaw(raw)
	class := meta.KeyClass(req.Class)
	tag, known := map[meta.KeyClass]string{meta.KeyEnclave: deviceKidTag, meta.KeyFile: deviceKidTag, meta.KeyServer: meta.ServerKidPrefix}[class]
	bad := err != nil || req.Principal == "" || len(req.Principal) > 256 || strings.ContainsAny(req.Principal, " \t\r\n") ||
		!known || class == meta.KeyServer && len(req.Repos) == 0 || len(req.Scopes) == 0 || !validKeyRepos(req.Repos) ||
		slices.ContainsFunc(req.Scopes, func(sc string) bool { return sc != string(grant.ScopeRead) && sc != string(grant.ScopeWrite) })
	if bad {
		return errBody
	}
	k := meta.Key{Kid: signing.KeyID(tag, pub), Principal: req.Principal, Public: pub.Raw(), Class: class, Scopes: req.Scopes, Repos: req.Repos}
	if err := s.index.CreateKey(r.Context(), k, operatorActor(c)); err != nil {
		if errors.Is(err, meta.ErrExists) {
			s.writeError(w, api.CodeGenerationConflict, "the key is already registered", nil)
			return nil
		}
		return err
	}
	s.reloadKeys(r)
	keys, err := s.index.Keys(r.Context())
	if err != nil {
		return err
	}
	for _, got := range keys {
		if got.Kid == k.Kid {
			s.writeJSON(w, http.StatusCreated, api.CreateKeyResponse{Kid: k.Kid, Key: keyView(got)})
			return nil
		}
	}
	return errors.New("server: the key that was stored is not in the registry")
}

func validKeyRepos(repos []string) bool {
	return len(repos) <= keyReposMax && !slices.ContainsFunc(repos, func(repo string) bool {
		_, err := store.ParseRepo(repo)
		return err != nil
	})
}

func (s *Server) setKeyRepos(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.KeyRepos
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	kid := r.PathValue("kid")
	if len(kid) > 128 || len(req.Repos) == 0 || !validKeyRepos(req.Repos) {
		return errBody
	}
	if err := s.index.SetKeyRepos(r.Context(), kid, req.Repos, operatorActor(c)); err != nil {
		return err
	}
	s.reloadKeys(r)
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) listKeys(w http.ResponseWriter, r *http.Request, _ call) error {
	rows, err := s.index.Keys(r.Context())
	if err != nil {
		return err
	}
	out := api.Keys{Keys: make([]api.Key, len(rows))}
	for i, row := range rows {
		out.Keys[i] = keyView(row)
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) revokeKey(w http.ResponseWriter, r *http.Request, c call) error {
	kid := r.PathValue("kid")
	if len(kid) > 128 {
		return errBody
	}
	if err := s.index.RevokeKey(r.Context(), kid, operatorActor(c)); err != nil {
		return err
	}
	s.reloadKeys(r)
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// reloadKeys makes this replica read the registry at once. The other replicas read it on their next reload. A failure is
// logged and never refuses the change that is stored.
func (s *Server) reloadKeys(r *http.Request) {
	if s.deviceKeys == nil {
		return
	}
	if err := s.deviceKeys.Reload(r.Context()); err != nil {
		s.logger.WarnContext(r.Context(), "key registry reload failed", "error", logSafe(err))
	}
}

// operatorActor is the actor of a key change: the subject of the operator grant, else its kid.
func operatorActor(c call) meta.Actor {
	who := c.claims.Subject
	if who == "" {
		who = c.claims.Kid
	}
	return meta.Actor{Principal: who}
}

func auditView(e meta.AuditEntry) api.AuditEntry {
	return api.AuditEntry{ID: e.ID, At: e.At.UTC().Format(time.RFC3339Nano), Route: e.Route, Repo: e.Repo, Ref: e.Ref, Result: e.Result,
		Principal: e.Actor.Principal, Device: e.Actor.Device, Agent: e.Actor.Agent, Label: e.Actor.Label, Class: string(e.Actor.Class), RequestID: e.RequestID}
}

func (s *Server) listAudit(w http.ResponseWriter, r *http.Request, _ call) error {
	q := r.URL.Query()
	f := meta.AuditFilter{Principal: q.Get("principal"), Kid: q.Get("kid"), Repo: q.Get("repo")}
	if v := q.Get("since"); v != "" {
		since, err := time.Parse(time.RFC3339, v)
		if err != nil {
			return errBody
		}
		f.Since = since
	}
	limit := 0
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return errBody
		}
		limit = n
	}
	rows, next, err := s.index.Audit(r.Context(), f, q.Get("cursor"), meta.AuditLimit(limit))
	if errors.Is(err, meta.ErrBadCursor) {
		return errBody
	}
	if err != nil {
		return err
	}
	out := api.AuditPage{Entries: make([]api.AuditEntry, len(rows)), Cursor: next}
	for i, row := range rows {
		out.Entries[i] = auditView(row)
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

// onBehalf is the actor of a merge grant that names who it acts for. The class is the one that the registry holds for
// the device key, empty when the registry does not know it.
func (s *Server) onBehalf(ctx context.Context, o *grant.OnBehalf) *meta.Actor {
	a := &meta.Actor{Principal: o.Principal, Device: o.Device, Agent: o.Agent, Label: o.Label}
	if s.deviceKeys != nil {
		a.Class = s.deviceKeys.Class(ctx, o.Device)
	}
	return a
}
