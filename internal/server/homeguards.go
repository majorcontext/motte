package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/coder/quartz"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const (
	homeAttempts = 3
	// homeAddPage bounds the names of one write of first commits, so it stays under the statement limits of a database.
	homeAddPage = 1000
)

const (
	homeNotDescended = "not_descended"
	homeUnproven     = "unproven"
	homeFixed        = "fixed"
)

type homeRefRefused struct {
	home, repo, ref, from, to, reason string
	walked                            int
}

func (e *homeRefRefused) code() api.Code {
	if e.reason == homeFixed {
		return api.CodeHomeRefChanged
	}
	return api.CodeHomeRefRewritten
}

func (e *homeRefRefused) accept() string { return acceptCommand(e.repo, e.ref, e.from, e.to) }

// acceptCommand is the command that accepts a move of the ref name, or with an empty to that it is gone. The home chose the
// name, so a shell must not read it.
func acceptCommand(repo, name, from, to string) string {
	if strings.ContainsFunc(name, func(c rune) bool {
		return !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("/._-", c))
	}) {
		name = "'" + strings.ReplaceAll(name, "'", `'\''`) + "'"
	}
	if to = "--to " + to; to == "--to " {
		to = "--gone"
	}
	return fmt.Sprintf("motte repo accept --from %s %s -- %s %s", from, to, strings.TrimPrefix(repo, repos.Prefix+":"), name)
}

func (e *homeRefRefused) Error() string {
	why := map[string]string{
		homeNotDescended: "which does not descend from it",
		homeUnproven:     fmt.Sprintf("and the newest %d commits do not prove that it descends from it", e.walked),
		homeFixed:        "and the ref is fixed",
	}[e.reason]
	return fmt.Sprintf("the server %q moved the guarded ref %q from %s to %s, %s. An operator who knows why accepts it with: %s", e.home, e.ref, e.from, e.to, why, e.accept())
}

func (e *homeRefRefused) details() map[string]any {
	return map[string]any{"home": e.home, "ref": e.ref, "from": e.from, "to": e.to, "reason": e.reason, "accept": e.accept()}
}

func validGuards(g *api.HomeGuards) bool {
	return len(g.Forward)+len(g.Fixed) <= maxProtectedPatterns &&
		!slices.ContainsFunc(slices.Concat(g.Forward, g.Fixed), func(p string) bool { return !refname.ValidPattern(p) })
}

func (s *Server) registerHomeGuards(mux *http.ServeMux) {
	s.handle(mux, "PUT /v1/repos/{path}/home-guards", s.setHomeGuards, grant.ScopeOperator)
	s.handle(mux, "POST /v1/repos/{path}/home-refs/accept", s.acceptHomeRef, grant.ScopeOperator)
	s.handle(mux, "GET /v1/home-actors/{id}", s.homeActor, grant.ScopeOperator)
}

const maxCreator = 256

// validCreator refuses U+FFFD, which the JSON decoder puts in the place of bytes that are no UTF-8.
func validCreator(s string) bool {
	return len(s) <= maxCreator && !strings.ContainsRune(s, utf8.RuneError) && !strings.ContainsFunc(s, unicode.IsControl)
}

func (s *Server) homeActor(w http.ResponseWriter, r *http.Request, _ call) error {
	id := r.PathValue("id")
	a, err := s.index.HomeActor(r.Context(), id)
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, api.HomeActor{ID: id, Home: a.Home, Creator: a.Creator, Workspace: a.Workspace})
	return nil
}

func (s *Server) setHomeGuards(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.HomeGuards
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	if !repoPath.MatchString(r.PathValue("path")) || !validGuards(&req) {
		return errBody
	}
	row, err := s.index.Repo(r.Context(), r.PathValue("path"))
	if err != nil {
		return err
	}
	repo := repos.Text(row.Path)
	if err := s.index.SetHomeGuards(r.Context(), repo, row.HomeID, meta.HomeGuards(req), meta.RepoAudit(meta.HomeGuardsRoute, meta.HomeGuardsReplaced, repo, "", operatorActor(c))); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) acceptHomeRef(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.AcceptHomeRef
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	if !repoPath.MatchString(r.PathValue("path")) || !refname.Valid(req.Ref) || !lowerHex(req.From, 40, 40) || req.Gone != (req.To == "") || !req.Gone && !lowerHex(req.To, 40, 40) {
		return errBody
	}
	row, err := s.index.Repo(r.Context(), r.PathValue("path"))
	if err != nil {
		return err
	}
	repo := repos.Text(row.Path)
	e := meta.RepoAudit(meta.HomeAcceptRoute, meta.HomeRefAccepted+" "+req.From+" "+cmp.Or(req.To, homeGone), repo, req.Ref, operatorActor(c))
	if err := s.index.AcceptHomeRef(r.Context(), meta.HomeRefMove{Repo: repo, HomeID: row.HomeID, Name: req.Ref, Old: req.From, Commit: req.To}, e); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

type homeRead struct {
	h *homePeer
	// id is the home ID that was read before any answer of h.
	id     string
	guards meta.HomeGuards
	repo   store.Repo
	// wait bounds the time that the request waits for copies, all together.
	wait *quartz.Timer
	// bring makes the new commit of a guarded ref be here. Nil copies it when this server lacks it.
	bring func(context.Context, gitpack.SHA) error
}

// key names what this process knows of the repository at the home in the time of one home ID. A push of an earlier time
// could start from a commit with a hole, so no replica may go on from it after the home closed and opened again.
func (hr *homeRead) key() string { return hr.repo.String() + " " + hr.id }

// readHome always reads the accepted commits before fetch reads the home. So a home that never moved a ref back can not
// look as if it had: what another replica accepted before was at the home before this read of it.
func (s *Server) readHome(r *http.Request, hr *homeRead, accepted func(context.Context) (map[string]string, error), fetch func(context.Context) ([]api.Ref, error)) ([]api.Ref, error) {
	for i := range homeAttempts {
		if i > 0 {
			now, err := s.homeOf(r.Context(), hr.repo, &meta.HomeElsewhere{Home: hr.h.name})
			if now == nil {
				return nil, err
			}
			hr.h, hr.id, hr.guards = now.h, now.id, now.guards
		}
		was, err := accepted(r.Context())
		if err != nil {
			return nil, err
		}
		refs, err := fetch(r.Context())
		if err != nil {
			return nil, err
		}
		settled, err := s.judgeHomeRefs(r, hr, was, refs)
		if err != nil {
			return nil, err
		}
		if settled {
			return refs, nil
		}
	}
	return nil, store.ErrBusy
}

// judgeHomeRefs checks refs against the accepted commits and moves these forward. It is false when another writer moved
// one of them, or changed the guards or the home, in between.
func (s *Server) judgeHomeRefs(r *http.Request, hr *homeRead, was map[string]string, refs []api.Ref) (bool, error) {
	first, moved := map[string]string{}, []api.Ref(nil)
	var refused error
	seen := make(map[string]bool, len(refs))
	for _, ref := range refs {
		if seen[ref.Name] || !refname.Valid(ref.Name) || !lowerHex(ref.Commit, 40, 40) {
			return false, &homeError{code: api.CodeHomeUnavailable, home: hr.h.name, reason: homeFailed}
		}
		seen[ref.Name] = true
		old, fixed := was[ref.Name], refname.MatchAny(hr.guards.Fixed, ref.Name)
		switch {
		case old == ref.Commit, !fixed && !refname.MatchAny(hr.guards.Forward, ref.Name):
		case old == "":
			first[ref.Name] = ref.Commit
		case fixed:
			if refused == nil {
				refused = s.refuse(hr, ref, old, homeFixed)
			}
		default:
			moved = append(moved, ref)
		}
	}
	settled := true
	names := slices.Sorted(maps.Keys(first))
	for page := range slices.Chunk(names, homeAddPage) {
		add := make(map[string]string, len(page))
		for _, name := range page {
			add[name] = first[name]
		}
		n, err := s.index.AddHomeRefs(r.Context(), hr.repo.String(), hr.id, add)
		if errors.Is(err, meta.ErrHomeChanged) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		settled = settled && n == len(add)
	}
	if refused != nil {
		return false, refused
	}
	for _, ref := range moved {
		old := was[ref.Name]
		if err := s.homeDescends(r, hr, ref, old); err != nil {
			return false, err
		}
		err := s.index.MoveHomeRef(r.Context(), meta.HomeRefMove{Repo: hr.repo.String(), HomeID: hr.id, Name: ref.Name, Old: old, Commit: ref.Commit, Under: &hr.guards})
		if errors.Is(err, meta.ErrHomeChanged) {
			return false, nil
		}
		var lost *meta.HomeRefConflict
		if errors.As(err, &lost) {
			settled = settled && lost.Current == ref.Commit
			continue
		}
		if err != nil {
			return false, err
		}
	}
	return settled, nil
}

func (s *Server) refuse(hr *homeRead, ref api.Ref, old, reason string) error {
	hr.h.calls.WithLabelValues(hr.h.name, "guard", reason).Inc()
	return &homeRefRefused{home: hr.h.name, repo: hr.repo.String(), ref: ref.Name, from: old, to: ref.Commit, reason: reason, walked: s.limits.AncestorWalk}
}

// homeDescends copies the new commit of a guarded ref and proves that it descends from old. A commit that the walk
// finds missing says nothing about the ref, so it is copied too and the walk starts again.
func (s *Server) homeDescends(r *http.Request, hr *homeRead, ref api.Ref, old string) error {
	reason, err := s.descendsFrom(r, hr, ref, old)
	if reason != "" {
		return s.refuse(hr, ref, old, reason)
	}
	return err
}

// descendsFrom returns why ref does not descend from old, or why that is not proven, and "" when it does.
func (s *Server) descendsFrom(r *http.Request, hr *homeRead, ref api.Ref, old string) (string, error) {
	tip, err := gitpack.ParseSHA(ref.Commit)
	if err != nil {
		return "", err
	}
	base, err := gitpack.ParseSHA(old)
	if err != nil {
		return "", err
	}
	hr.h.resumeFrom(hr.repo, base)
	need, bring := tip, hr.bring
	if bring == nil {
		bring = func(ctx context.Context, sha gitpack.SHA) error {
			return s.copyMissing(ctx, hr.repo, hr.h, hr.wait, sha)
		}
	}
	for range homeAttempts {
		if err := bring(r.Context(), need); err != nil {
			return "", homeLacks(err, hr.h, need)
		}
		err := s.walkHome(r, hr.repo, tip, base)
		var gap *walkGapError
		switch {
		case errors.As(err, &gap):
			need = gap.commit
			continue
		case errors.Is(err, errWalkTooLong):
			return homeUnproven, nil
		case errors.Is(err, errUpstreamBehind):
			return homeNotDescended, nil
		}
		return "", err
	}
	return "", &homeError{code: api.CodeHomeCopying, home: hr.h.name, commit: ref.Commit}
}

func (s *Server) walkHome(r *http.Request, repo store.Repo, tip, old gitpack.SHA) error {
	if err := s.drainBefore(r.Context(), repo.String(), tip.String()); err != nil {
		return err
	}
	const base = reserveRead + upstreamWalkBytes
	release, err := s.reserve(r, base)
	if err != nil {
		return err
	}
	hold := s.holding(r, base, release)
	defer hold.drop()
	rd, err := s.objects.Reader(r.Context(), repo)
	if err != nil {
		return err
	}
	return s.descends(r.Context(), rd, tip, old, func(size int64) error { return hold.grow(upstreamWalkBytes + readCost(size, 3)) })
}

// homeLacks is err, or the answer for a commit that the home names and does not have.
func homeLacks(err error, h *homePeer, commit gitpack.SHA) error {
	if errors.Is(err, store.ErrNotFound) {
		return &homeError{code: api.CodeHomeUnavailable, home: h.name, reason: homeFailed, commit: commit.String()}
	}
	return err
}
