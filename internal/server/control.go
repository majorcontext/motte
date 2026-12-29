package server

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/access"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

func (s *Server) registerControlPlane(mux *http.ServeMux) {
	s.register(mux, "POST /v1/repos", s.createRepo, []grant.Scope{grant.ScopeOperator}, s.adminAuthenticate, "")
	s.registerNamed(mux, "GET /v1/repos", s.listRepos, []grant.Scope{grant.ScopeOperator, grant.ScopeRead, grant.ScopeWrite, grant.ScopeMerge, grant.ScopeImport, grant.ScopeNode})
	s.handle(mux, "GET /v1/repos/{path}", s.getRepo, grant.ScopeOperator, grant.ScopeRead)
	s.handle(mux, "PUT /v1/repos/{path}", s.putRepo, grant.ScopeOperator)
	s.handle(mux, "DELETE /v1/repos/{path}", s.deleteRepo, grant.ScopeOperator)
	s.handle(mux, "PUT /v1/workspaces/{id}/claim", s.claim, grant.ScopeOperator)
	if s.nodeKeys {
		s.handle(mux, bindRoute, s.bindWorkspace, grant.ScopeNode)
		s.handle(mux, "POST /v1/node-keys", s.putNodeKey, grant.ScopeNodeKey)
	}
	s.handle(mux, "POST /v1/workspaces/{id}/flush", s.flush, grant.ScopeOperator)
	s.handle(mux, "DELETE /v1/workspaces/{id}", s.deleteWorkspace, grant.ScopeOperator)
	s.registerUserTokens(mux)
	s.registerKeys(mux)
	s.registerRefPolicy(mux)
	s.registerHomeGuards(mux)
	s.registerHomeMove(mux)
	s.registerHomeReturn(mux)
	s.registerHomeClose(mux)
	s.registerHomeCopy(mux)
	s.registerHomeBack(mux)
	s.registerLands(mux)
	s.registerPositions(mux)
	s.registerEvents(mux)
}

func repoView(r meta.Repo) api.Repo {
	return api.Repo{Repo: repos.Prefix + ":" + r.Path, Path: r.Path, Name: r.Name, Owner: r.Owner, CreatedAt: r.CreatedAt.UTC().Format(time.RFC3339), Home: r.Home, Guards: (*api.HomeGuards)(r.Guards)}
}

func (s *Server) createRepo(w http.ResponseWriter, r *http.Request, _ call) error {
	var req api.CreateRepoRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	name, err := repos.ValidName(req.Name)
	if err != nil || len(req.Owner) == 0 || len(req.Owner) > 256 {
		return errBody
	}
	path := repos.NewPath()
	if req.ID != "" {
		if !landID.MatchString(req.ID) {
			return errBody
		}
		path = repos.PathOf(req.ID)
		switch row, err := s.index.Repo(r.Context(), path); {
		case err == nil:
			if row.Name != name || row.Owner != req.Owner || row.Home != "" {
				return errBody
			}
			s.writeJSON(w, http.StatusCreated, api.CreateRepoResponse{Path: path})
			return nil
		case errors.Is(err, meta.ErrRepoDeleted):
			return errIDDeleted
		case !errors.Is(err, meta.ErrNotFound):
			return err
		}
	}
	if err := s.newRepo(r.Context(), meta.Repo{Path: path, Name: name, Owner: req.Owner}); err != nil {
		if errors.Is(err, meta.ErrRepoDeleted) {
			return errIDDeleted
		}
		if !errors.Is(err, meta.ErrExists) || req.ID == "" {
			return err
		}
		return s.createRepoAgain(w, r, path, name, req.Owner)
	}
	s.writeJSON(w, http.StatusCreated, api.CreateRepoResponse{Path: path})
	return nil
}

// createRepoAgain answers a create whose id a concurrent create took first.
func (s *Server) createRepoAgain(w http.ResponseWriter, r *http.Request, path, name, owner string) error {
	row, err := s.index.Repo(r.Context(), path)
	if errors.Is(err, meta.ErrRepoDeleted) {
		return errIDDeleted
	}
	if err != nil {
		return err
	}
	if row.Name != name || row.Owner != owner || row.Home != "" {
		return errBody
	}
	s.writeJSON(w, http.StatusCreated, api.CreateRepoResponse{Path: path})
	return nil
}

var repoPath = regexp.MustCompile(`^repo_[0-9A-Za-z]{26}$`)

func (s *Server) putRepo(w http.ResponseWriter, r *http.Request, _ call) error {
	var req api.PutRepoRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	path := r.PathValue("path")
	name, err := repos.ValidName(req.Name)
	if err != nil || len(req.Owner) == 0 || len(req.Owner) > 256 || !repoPath.MatchString(path) {
		return errBody
	}
	if _, known := s.homes.byName[req.Home]; req.Home != "" && !known || (req.Home != "") != (req.Guards != nil) || req.Guards != nil && !validGuards(req.Guards) {
		return errBody
	}
	want := meta.Repo{Path: path, Name: name, Owner: req.Owner, Home: req.Home, Guards: (*meta.HomeGuards)(req.Guards)}
	err = s.requireRepo(r.Context(), want)
	if errors.Is(err, meta.ErrNotFound) && !errors.Is(err, meta.ErrRepoDeleted) {
		if err = s.newRepo(r.Context(), want); errors.Is(err, meta.ErrExists) {
			err = s.requireRepo(r.Context(), want)
		}
	}
	if errors.Is(err, meta.ErrRepoDeleted) {
		return errIDDeleted
	}
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusCreated, api.CreateRepoResponse{Path: path})
	return nil
}

// requireRepo is errRepoDiffers when the repository at the path of want has other values.
func (s *Server) requireRepo(ctx context.Context, want meta.Repo) error {
	row, err := s.index.Repo(ctx, want.Path)
	if err == nil && (row.Name != want.Name || row.Owner != want.Owner || row.Home != want.Home) {
		return errRepoDiffers
	}
	return err
}

func (s *Server) newRepo(ctx context.Context, repo meta.Repo) error {
	if repo.Home != "" {
		return s.index.CreateRepo(ctx, repo, repos.Text(repo.Path), "")
	}
	names, err := s.objects.PutObjects(ctx, store.Repo{Prefix: repos.Prefix, Path: repo.Path}, repos.RootObjects(s.now()))
	if err != nil {
		return err
	}
	if err := s.index.CreateRepo(ctx, repo, repos.Text(repo.Path), names[1].String()); err != nil {
		return err
	}
	s.notify()
	return nil
}

const (
	reposDefault = 100
	reposMax     = 1000
)

type repoCursor struct {
	At   *int64 `json:"t"`
	Path string `json:"p"`
}

type listedRepo struct {
	at   int64
	key  string
	view api.Repo
}

func encodeRepoCursor(r listedRepo) string {
	b, _ := json.Marshal(repoCursor{At: &r.at, Path: r.key})
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeRepoCursor(text string) (at int64, key string, err error) {
	if text == "" {
		return math.MaxInt64, "", nil
	}
	b, err := base64.RawURLEncoding.DecodeString(text)
	var c repoCursor
	if err != nil || json.Unmarshal(b, &c) != nil || c.Path == "" || c.At == nil || *c.At < 0 {
		return 0, "", errBody
	}
	return *c.At, c.Path, nil
}

func nativeListed(row meta.Repo) listedRepo {
	view := repoView(row)
	return listedRepo{at: row.CreatedAt.UnixMicro(), key: row.Path, view: view}
}

func importedListed(text string) listedRepo {
	return listedRepo{key: text, view: api.Repo{Repo: text}}
}

func (s *Server) namedRepos(ctx context.Context, v access.Visible) ([]listedRepo, error) {
	var out []listedRepo
	if v.All {
		rows, err := s.index.Repos(ctx)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			out = append(out, nativeListed(row))
		}
		texts, err := s.index.ManifestRepos(ctx)
		if err != nil {
			return nil, err
		}
		for _, text := range texts {
			if repo, err := store.ParseRepo(text); err == nil && repo.Prefix != repos.Prefix {
				out = append(out, importedListed(text))
			}
		}
	} else {
		for _, name := range v.Repos {
			repo, err := store.ParseRepo(name)
			if err != nil || slices.ContainsFunc(out, func(l listedRepo) bool { return l.view.Repo == name }) {
				continue
			}
			if repo.Prefix != repos.Prefix {
				m, err := s.index.Manifest(ctx, name)
				switch {
				case err == nil && m.Generation > 0:
					out = append(out, importedListed(name))
				case err != nil && !errors.Is(err, meta.ErrNotFound):
					return nil, err
				}
				continue
			}
			row, err := s.index.Repo(ctx, repo.Path)
			if errors.Is(err, meta.ErrNotFound) || errors.Is(err, meta.ErrRepoDeleted) {
				continue
			}
			if err != nil {
				return nil, err
			}
			out = append(out, nativeListed(row))
		}
	}
	slices.SortFunc(out, func(a, b listedRepo) int {
		if a.at != b.at {
			return cmp.Compare(b.at, a.at)
		}
		return strings.Compare(b.key, a.key)
	})
	return out, nil
}

func (s *Server) listRepos(w http.ResponseWriter, r *http.Request, c call) error {
	q := r.URL.Query()
	afterAt, afterKey, err := decodeRepoCursor(q.Get("cursor"))
	if err != nil {
		return err
	}
	limit := reposDefault
	if v := q.Get("limit"); v != "" {
		if limit, err = strconv.Atoi(v); err != nil || limit < 1 || limit > reposMax {
			return errBody
		}
	}
	rows, err := s.namedRepos(r.Context(), c.visible)
	if err != nil {
		return err
	}
	rows = slices.DeleteFunc(rows, func(row listedRepo) bool {
		return row.at > afterAt || row.at == afterAt && afterKey != "" && row.key >= afterKey
	})
	out := api.Repos{Repos: []api.Repo{}}
	for i, row := range rows {
		if i == limit {
			out.Cursor = encodeRepoCursor(rows[i-1])
			break
		}
		out.Repos = append(out.Repos, row.view)
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) getRepo(w http.ResponseWriter, r *http.Request, c call) error {
	if c.claims.Scope == grant.ScopeRead && c.claims.Repo != repos.Prefix+":"+r.PathValue("path") {
		return errForbidden
	}
	row, err := s.index.Repo(r.Context(), r.PathValue("path"))
	if err != nil {
		return err
	}
	view := repoView(row)
	if row.Opening != nil {
		view.Opening = s.closedCopy(row.Home, row.Opening.ClosedID)
	}
	s.writeJSON(w, http.StatusOK, view)
	return nil
}

func (s *Server) claim(w http.ResponseWriter, r *http.Request, _ call) error {
	id := r.PathValue("id")
	var req api.ClaimRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	repo, err := store.ParseRepo(req.Repo)
	if !store.ValidWorkspaceID(id) || err != nil || req.Epoch == 0 || req.Owner == "" || !validCreator(req.Creator) || !validPlace(req.Placement, req.Node) {
		return errBody
	}
	if req.Placement != 0 && !s.nodeKeys {
		return errNodeKeysOff
	}
	if repo.Prefix == repos.Prefix {
		row, err := s.index.Repo(r.Context(), repo.Path)
		if err := ownerError(row, err, req.Owner); err != nil {
			return err
		}
	}
	ws, err := s.index.ClaimAs(r.Context(), id, meta.Claim{Epoch: req.Epoch, Placement: req.Placement, Node: req.Node, Owner: req.Owner, Repo: req.Repo, Creator: req.Creator})
	if errors.Is(err, meta.ErrRepoDeleted) {
		return errForbidden
	}
	if err != nil {
		return err
	}
	if ws.Epoch != req.Epoch || req.Placement != 0 && ws.Placement != req.Placement {
		return errClaimLost
	}
	if req.Node != "" && ws.Node != req.Node {
		return meta.ErrBoundElsewhere
	}
	s.writeJSON(w, http.StatusOK, api.ClaimResponse{Epoch: ws.Epoch, Placement: ws.Placement, Node: ws.Node, Op: ws.Op, Snapshot: ws.Snapshot})
	return nil
}

func (s *Server) flush(w http.ResponseWriter, r *http.Request, _ call) error {
	var req api.FlushRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	if !store.ValidWorkspaceID(r.PathValue("id")) || req.Epoch == 0 || req.Generation < 0 ||
		!lowerHex(req.Op, 16, 128) || (req.Prev != "" && !lowerHex(req.Prev, 16, 128)) || (len(req.Snapshot) != 40 && len(req.Snapshot) != 64) || !lowerHex(req.Snapshot, 40, 64) {
		return errBody
	}
	if err := s.index.Flush(r.Context(), r.PathValue("id"), req.Epoch, req.Generation, req.Prev, req.Op, req.Snapshot); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) deleteWorkspace(w http.ResponseWriter, r *http.Request, _ call) error {
	if !store.ValidWorkspaceID(r.PathValue("id")) {
		return errBody
	}
	if err := s.index.Delete(r.Context(), r.PathValue("id")); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// adminAuthenticate tries the grant of the request, then a person who holds the scope admin.
func (s *Server) adminAuthenticate(r *http.Request) (grant.Claims, error) {
	if c, err := s.bearer(r); err == nil {
		return c, nil
	}
	return s.personAuth.Authenticate(r, "")
}
