package server

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const maxProtectedPatterns = 100

// refWrite is one change of a ref. A store-plane write compares on the generation Expect and sets the commit SHA, or
// removes the ref. A git push has ByCommit set and compares on the commit Old, and an empty Old or New means that
// the ref is absent.
type refWrite struct {
	Name     string
	Expect   int64
	SHA      string
	Remove   bool
	ByCommit bool
	Old, New string
}

// writeRefAs is the one path that moves a ref, for every route. A merge grant writes with no workspace fence and may
// write a protected ref. A write grant writes the same way, by commit, or by generation when another server signed it,
// and may not write a protected ref. A node grant writes by generation under its epoch fence and may not write a protected ref. Any other grant, and a mode that
// a scope does not use, moves no ref. A write that succeeds wakes the delivery worker.
func (s *Server) writeRefAs(ctx context.Context, c call, w refWrite) (meta.Ref, error) {
	ref, err := s.moveRef(ctx, c, w)
	if err == nil {
		s.notify()
		s.keepWalk(c.claims.Repo, ref.Name, ref.Generation, ref.Commit)
	}
	return ref, err
}

// keepWalk asks the object service to keep the default commit walk of the new tip of a ref that the service keeps
// walks for. It does nothing for a ref that was removed, and no failure of it reaches the write.
func (s *Server) keepWalk(repoText, ref string, gen int64, commit string) {
	if !s.keptRef(ref) || commit == "" {
		return
	}
	repo, err := store.ParseRepo(repoText)
	if err != nil {
		return
	}
	tip, err := gitpack.ParseSHA(commit)
	if err != nil {
		return
	}
	s.objects.KeepWalk(repo, ref, gen, tip)
}

func (s *Server) moveRef(ctx context.Context, c call, w refWrite) (meta.Ref, error) {
	repo, scope := c.claims.Repo, c.claims.Scope
	switch {
	case scope == grant.ScopeMerge, scope == grant.ScopeWrite && (w.ByCommit || c.fromServer()), scope == grant.ScopeNode && !w.ByCommit:
	default:
		return meta.Ref{}, errWrongScope
	}
	if scope == grant.ScopeMerge && !c.claims.MovesRef(w.Name) {
		return meta.Ref{}, errRefNotGranted
	}
	if err := c.ownsRefs(); err != nil {
		return meta.Ref{}, err
	}
	if err := s.refProtected(ctx, scope, repo, w.Name); err != nil {
		return meta.Ref{}, s.homeBefore(ctx, repo, err)
	}
	if c.fromServer() && !w.Remove {
		if err := s.holdsCommit(ctx, c, w.SHA); err != nil {
			return meta.Ref{}, err
		}
	}
	if target := drainTarget(w); target != "" {
		if err := s.drainBefore(ctx, repo, target); err != nil {
			return meta.Ref{}, s.homeBefore(ctx, repo, err)
		}
	}
	var num meta.Numbering
	if scope == grant.ScopeMerge {
		var err error
		if num, err = s.numberWrite(ctx, c, w); err != nil {
			return meta.Ref{}, err
		}
	}
	ctx, endSwap := store.StartSpan(ctx, "vcs.ref.swap")
	ref, err := s.writeRef(ctx, c, w, num)
	endSwap(err)
	return ref, err
}

// holdsCommit is store.ErrNotFound for a name that this server lacks or that is no commit.
func (s *Server) holdsCommit(ctx context.Context, c call, sha string) error {
	err := s.requireCommit(ctx, c, sha)
	if errors.Is(err, errNotFastForward) {
		return store.ErrNotFound
	}
	return err
}

// homeBefore puts the refusal of a repository with a home elsewhere before err, the failure of a step that runs before
// the unit of a ref write. A node call has read no repository row, and one on each write would cost a round trip.
func (s *Server) homeBefore(ctx context.Context, repo string, err error) error {
	path, native := strings.CutPrefix(repo, repos.Prefix+":")
	if !native {
		return err
	}
	if row, rowErr := s.index.Repo(ctx, path); rowErr == nil && row.Home != "" {
		return &meta.HomeElsewhere{Home: row.Home}
	}
	return err
}

func (s *Server) writeRef(ctx context.Context, c call, w refWrite, num meta.Numbering) (meta.Ref, error) {
	repo, scope := c.claims.Repo, c.claims.Scope
	switch {
	case w.ByCommit:
		return s.index.UpdateRefNumbered(ctx, repo, w.Name, w.Old, w.New, scopeKind(scope), num, c.actor)
	case scope != grant.ScopeNode && w.Remove:
		return meta.Ref{}, s.index.MergeDeleteRef(ctx, repo, w.Name, w.Expect, scopeKind(scope), c.actor)
	case scope != grant.ScopeNode:
		return s.index.MergeRefNumbered(ctx, repo, w.Name, w.Expect, w.SHA, scopeKind(scope), num, c.actor)
	case w.Remove:
		return meta.Ref{}, s.fenced(c).DeleteRef(ctx, c.claims.WS, c.claims.Epoch, repo, w.Name, w.Expect)
	}
	return s.fenced(c).SwapRef(ctx, c.claims.WS, c.claims.Epoch, repo, w.Name, w.Expect, w.SHA)
}

// refProtected is errProtected when a protected pattern of the repo matches the ref and the scope may not write a
// protected ref. A merge grant may.
func (s *Server) refProtected(ctx context.Context, scope grant.Scope, repo, name string) error {
	if _, upstream := upstreamBranch(name); upstream {
		return errProtected
	}
	if scope == grant.ScopeMerge {
		return nil
	}
	rules, err := s.index.RefRules(ctx, repo)
	if err != nil {
		return err
	}
	if refname.MatchAny(rules.Protected, name) {
		return errProtected
	}
	return nil
}

// scopeKind is the writer kind that the event of a write with no workspace records.
func scopeKind(scope grant.Scope) string {
	if scope == grant.ScopeMerge {
		return meta.WriterMerge
	}
	return meta.WriterWrite
}

func (s *Server) registerRefPolicy(mux *http.ServeMux) {
	s.handle(mux, "PUT /v1/repos/{repo}/protected-refs", s.setProtectedRefs, grant.ScopeOperator)
	s.handle(mux, "GET /v1/repos/{repo}/protected-refs", s.getRefRules(protectedOf), grant.ScopeOperator, grant.ScopeRead)
	s.handle(mux, "PUT /v1/repos/{repo}/fixed-refs", s.setFixedRefs, grant.ScopeOperator)
	s.handle(mux, "GET /v1/repos/{repo}/fixed-refs", s.getRefRules(fixedOf), grant.ScopeOperator)
}

func protectedOf(r meta.RefRules) []string { return r.Protected }
func fixedOf(r meta.RefRules) []string     { return r.Fixed }

func (s *Server) readPatterns(w http.ResponseWriter, r *http.Request) ([]string, error) {
	var req api.ProtectedRefs
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return nil, err
	}
	if _, err := store.ParseRepo(r.PathValue("repo")); err != nil || !validPatterns(req.Patterns) {
		return nil, errBody
	}
	return req.Patterns, nil
}

func validPatterns(patterns []string) bool {
	return len(patterns) <= maxProtectedPatterns && !slices.ContainsFunc(patterns, func(p string) bool { return !refname.ValidPattern(p) })
}

func validRules(r api.RefRules) bool { return validPatterns(r.Protected) && validPatterns(r.Fixed) }

func (s *Server) setProtectedRefs(w http.ResponseWriter, r *http.Request, c call) error {
	patterns, err := s.readPatterns(w, r)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(patterns, func(p string) bool { return strings.HasPrefix(p, "refs/heads/") }) {
		s.writeError(w, api.CodeInvalidBody, "a pattern is matched against the stored name of a ref, and the stored name of a branch has no refs/heads/: send main, not refs/heads/main", nil)
		return nil
	}
	if err := s.index.SetProtectedRefs(r.Context(), r.PathValue("repo"), patterns, time.Unix(c.claims.Exp, 0)); err != nil {
		return err
	}
	return s.writePatterns(w, r, protectedOf)
}

func (s *Server) setFixedRefs(w http.ResponseWriter, r *http.Request, c call) error {
	patterns, err := s.readPatterns(w, r)
	if err != nil {
		return err
	}
	repo := r.PathValue("repo")
	if err := s.index.SetFixedRefs(r.Context(), repo, patterns, time.Unix(c.claims.Exp, 0), meta.RepoAudit(meta.FixedRefsRoute, meta.FixedRefsReplaced, repo, "", operatorActor(c))); err != nil {
		return err
	}
	return s.writePatterns(w, r, fixedOf)
}

func (s *Server) getRefRules(list func(meta.RefRules) []string) handlerFunc {
	return func(w http.ResponseWriter, r *http.Request, c call) error {
		if c.claims.Scope == grant.ScopeRead && c.claims.Repo != r.PathValue("repo") {
			return errForbidden
		}
		return s.getPatterns(w, r, list)
	}
}

func (s *Server) getPatterns(w http.ResponseWriter, r *http.Request, list func(meta.RefRules) []string) error {
	if _, err := store.ParseRepo(r.PathValue("repo")); err != nil {
		return errBody
	}
	if path, native := strings.CutPrefix(r.PathValue("repo"), repos.Prefix+":"); native {
		row, err := s.index.Repo(r.Context(), path)
		if err != nil && !errors.Is(err, meta.ErrNotFound) {
			return err
		}
		if row.Home != "" {
			return &meta.HomeElsewhere{Home: row.Home}
		}
	}
	return s.writePatterns(w, r, list)
}

func (s *Server) writePatterns(w http.ResponseWriter, r *http.Request, list func(meta.RefRules) []string) error {
	rules, err := s.index.RefRules(r.Context(), r.PathValue("repo"))
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, api.ProtectedRefs{Patterns: append([]string{}, list(rules)...)})
	return nil
}

// keptRef is true for a ref of the walk refs and for the upstream tip of one.
func (s *Server) keptRef(ref string) bool {
	if branch, ok := upstreamBranch(ref); ok {
		ref = branch
	}
	return s.walkRefs[ref]
}

// walkTips are the commits of the refs that the service keeps walks for. A ref that cannot be read is left out, because
// a walk needs none of them.
func (s *Server) walkTips(ctx context.Context, repo store.Repo) []gitpack.SHA {
	var tips []gitpack.SHA
	for _, name := range s.keptRefs() {
		ref, err := s.index.Ref(ctx, repo.String(), name)
		if err != nil {
			continue
		}
		if tip, err := gitpack.ParseSHA(ref.Commit); err == nil && !slices.Contains(tips, tip) {
			tips = append(tips, tip)
		}
	}
	return tips
}

func drainTarget(w refWrite) string {
	if w.Remove {
		return ""
	}
	return w.SHA + w.New
}
