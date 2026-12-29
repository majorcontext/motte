package server

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const (
	// homeGone is the reason of a ref that the server had and the list of an open lacks.
	homeGone = "gone"
	// maxBack bounds the refs that one answer names.
	maxBack = 100
	// backTime bounds the walks for the refs that no guard keeps. Nothing depends on them.
	backTime = 2 * time.Second
	// replacedPage bounds the rows of one answer.
	replacedPage = 1000
)

func (s *Server) registerHomeBack(mux *http.ServeMux) {
	s.handle(mux, "POST /v1/repos/{path}/home-move/check", s.checkHomeMove, grant.ScopeOperator)
	s.handle(mux, "GET /v1/repos/{path}/home-state", s.getHomeState, grant.ScopeOperator)
	s.handle(mux, "GET /v1/repos/{path}/replaced-refs", s.getReplacedRefs, grant.ScopeOperator)
}

// getHomeState answers from more than one read. A caller that needs one state asks twice and compares: each change of the
// home gives a new HomeID, and each move has its own start.
func (s *Server) getHomeState(w http.ResponseWriter, r *http.Request, _ call) error {
	out, path := api.HomeState{Server: s.audience}, r.PathValue("path")
	row, err := s.index.Repo(r.Context(), path)
	if errors.Is(err, meta.ErrNotFound) || errors.Is(err, meta.ErrRepoDeleted) {
		s.writeJSON(w, http.StatusOK, out)
		return nil
	}
	if err != nil {
		return err
	}
	out.Known, out.Home, out.HomeID, out.Opening = true, row.Home, row.HomeID, row.Opening != nil
	peer := row.Home
	if peer == "" {
		m, err := s.index.Move(r.Context(), repos.Text(path))
		if err == nil {
			move := s.moveView(m)
			out.Move, out.Held, peer = &move, m.HoldUntil.After(s.now()), m.Home
		} else if !errors.Is(err, meta.ErrNotFound) {
			return err
		}
	}
	if h := s.homes.byName[peer]; h != nil {
		out.PeerURL = h.URL
	}
	replaced, err := s.index.ReplacedRefs(r.Context(), repos.Text(path), meta.ReplacedRef{}, 1)
	if err != nil {
		return err
	}
	out.Replaced = len(replaced) > 0
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) getReplacedRefs(w http.ResponseWriter, r *http.Request, _ call) error {
	row, err := s.index.Repo(r.Context(), r.PathValue("path"))
	if err != nil {
		return err
	}
	var after meta.ReplacedRef
	if cursor := r.URL.Query().Get("after"); cursor != "" {
		var ok bool
		if after.Kind, after.Name, ok = strings.Cut(cursor, "/"); !ok {
			return errBody
		}
	}
	replaced, err := s.index.ReplacedRefs(r.Context(), repos.Text(row.Path), after, replacedPage+1)
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, replacedView(replaced, replacedPage))
	return nil
}

// replacedView is a page of at most limit refs. One more in replaced means that another page follows.
func replacedView(replaced []meta.ReplacedRef, limit int) api.ReplacedRefs {
	out := api.ReplacedRefs{Refs: make([]api.ReplacedRef, min(len(replaced), limit))}
	for i := range out.Refs {
		out.Refs[i] = api.ReplacedRef(replaced[i])
	}
	if len(replaced) > limit {
		out.Cursor = replaced[limit-1].Kind + "/" + replaced[limit-1].Name
	}
	return out
}

// arrival is the list of an open. walk returns why a commit of it does not descend from an old one, or "".
type arrival struct {
	repo string
	refs map[string]string
	walk func(ref api.Ref, old string) (string, error)
}

func (s *Server) arriving(repo string, refs []api.Ref, walk func(api.Ref, string) (string, error)) arrival {
	a := arrival{repo: repo, refs: make(map[string]string, len(refs)), walk: walk}
	for _, ref := range refs {
		a.refs[ref.Name] = ref.Commit
	}
	return a
}

// back compares the ref name with the commits that it had, the last accepted one first. An empty one accepts that the ref
// is gone. One commit that it keeps is enough. It returns nil for a ref that loses nothing.
func (a arrival) back(name string, fixed bool, had []string) (*api.RefBack, error) {
	now := a.refs[name]
	if slices.Contains(had, now) {
		return nil, nil
	}
	had = slices.DeleteFunc(slices.Clone(had), func(commit string) bool { return commit == "" })
	out := &api.RefBack{Name: name, From: had[0], To: now, Reason: homeGone}
	switch {
	case now == "":
		return out, nil
	case fixed:
		out.Reason = homeFixed
		return out, nil
	}
	for i := len(had) - 1; i >= 0; i-- {
		why, err := a.walk(api.Ref{Name: name, Commit: now}, had[i])
		if err != nil || why == "" {
			return nil, err
		}
		out.Reason = why
	}
	return out, nil
}

// guarded refuses an arrival that would move a ref of had that g guards back, or remove it. It names all of them.
func (a arrival) guarded(home string, g meta.HomeGuards, had map[string][]string) error {
	refused := &moveRefused{reason: api.MoveRefGoesBack, home: home}
	for _, name := range slices.Sorted(maps.Keys(had)) {
		fixed := refname.MatchAny(g.Fixed, name)
		if !fixed && !refname.MatchAny(g.Forward, name) {
			continue
		}
		back, err := a.back(name, fixed, had[name])
		if err != nil {
			return err
		}
		if back == nil {
			continue
		}
		if back.Accept = acceptCommand(a.repo, name, back.From, back.To); len(refused.back) < maxBack {
			refused.back = append(refused.back, *back)
		} else {
			refused.more++
		}
	}
	if len(refused.back) == 0 {
		return nil
	}
	return refused
}

// loose lists the refs of had that no guard of g keeps and that go back or away. A ref that it cannot compare counts as left.
func (a arrival) loose(now func() time.Time, g meta.HomeGuards, had map[string]string) api.HomeOpenCheck {
	out, end := api.HomeOpenCheck{Refs: []api.RefBack{}}, now().Add(backTime)
	for _, name := range slices.Sorted(maps.Keys(had)) {
		if refname.MatchAny(g.Fixed, name) || refname.MatchAny(g.Forward, name) {
			continue
		}
		if at := a.refs[name]; at != "" && at != had[name] && now().After(end) {
			out.Left++
			continue
		}
		back, err := a.back(name, false, []string{had[name]})
		switch {
		case err != nil:
			out.Left++
		case back == nil:
		case len(out.Refs) < maxBack:
			out.Refs = append(out.Refs, *back)
		default:
			out.More++
		}
	}
	return out
}

// why turns the end of a walk into the reason of a refusal.
func why(err error) (string, error) {
	var gap *walkGapError
	switch {
	case errors.Is(err, errWalkTooLong), errors.As(err, &gap):
		return homeUnproven, nil
	case errors.Is(err, errUpstreamBehind):
		return homeNotDescended, nil
	}
	return "", err
}

// walkHeld walks commits that this server holds with all that they reach.
func (s *Server) walkHeld(r *http.Request, repo store.Repo) func(api.Ref, string) (string, error) {
	return func(ref api.Ref, old string) (string, error) {
		pair, err := storedSHAs([]string{ref.Commit, old})
		if err != nil {
			return "", err
		}
		return why(s.walkHome(r, repo, pair[0], pair[1]))
	}
}

// copyArrival compares the refs of req with the last list of the closed copy, and with what an operator accepted since. The
// guards are the rules of the copy and the ones that it gets.
func (s *Server) copyArrival(r *http.Request, c call, req api.OpenHomeCopy) (out api.HomeOpenCheck, mark string, err error) {
	ctx, repo := r.Context(), c.repo.String()
	last, err := s.index.ClosedHome(ctx, repo, c.claims.Kid)
	if err == nil && last.HomeID != req.HomeID {
		err = meta.ErrHomeChanged
	}
	if err != nil {
		return out, "", copyRefused(err)
	}
	if !req.Check {
		if mark, err = s.index.MarkHome(ctx, repo, req.HomeID); err != nil {
			return out, "", copyRefused(err)
		}
	}
	accepted, err := s.index.HomeRefs(ctx, repo)
	if err != nil {
		return out, "", err
	}
	g := meta.HomeGuards{Forward: slices.Concat(last.Rules.Protected, req.Guards.Forward), Fixed: slices.Concat(last.Rules.Fixed, req.Guards.Fixed)}
	listed, had := map[string]string{}, map[string][]string{}
	for _, ref := range last.Refs {
		if _, upstream := upstreamBranch(ref.Name); upstream {
			continue
		}
		listed[ref.Name] = ref.Commit
		if commit, ok := accepted[ref.Name]; ok {
			had[ref.Name] = append(had[ref.Name], commit)
		}
		had[ref.Name] = append(had[ref.Name], ref.Commit)
	}
	a := s.arriving(repo, req.Refs, s.walkHeld(r, c.repo))
	if err := a.guarded("", g, had); err != nil {
		return out, "", err
	}
	if req.Check {
		out = a.loose(s.now, g, listed)
	}
	return out, mark, nil
}

// checkHomeMove asks the closed copy of the move that runs, or of the one that switched and did not open yet.
func (s *Server) checkHomeMove(w http.ResponseWriter, r *http.Request, _ call) error {
	var req api.CheckHomeMove
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	ctx, path := r.Context(), r.PathValue("path")
	if !repoPath.MatchString(path) || !validGuards(&req.Guards) {
		return errBody
	}
	row, err := s.index.Repo(ctx, path)
	if err != nil {
		return err
	}
	out := api.HomeOpenCheck{Refs: []api.RefBack{}}
	if row.Opening != nil {
		var h *homePeer
		var open api.OpenHomeCopy
		if h, open, err = s.openingCopy(ctx, row); err == nil {
			open.Check = true
			out, err = h.openCopy(ctx, repos.Text(path), open)
		}
	} else {
		err = s.inStep(ctx, repos.Text(path), func(st *homeStep) error {
			p, _, err := st.newPass(ctx, req.WithoutUpstream)
			if err != nil || st.closed == "" {
				return err
			}
			rules, err := s.index.RefRules(ctx, st.repo)
			if err == nil {
				out, err = p.wouldOpen(ctx, rulesView(rules), req.Guards)
			}
			return err
		})
	}
	if err != nil {
		return asMoveRefused(err)
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

// checkHomeReturn compares the refs of the home, or its last list when it is closed, with what this server knows of them.
func (s *Server) checkHomeReturn(w http.ResponseWriter, r *http.Request, _ call, hr *homeRead) error {
	ctx, repo := r.Context(), hr.repo.String()
	refs, err := s.lastReturn(r, hr)
	var refused *moveRefused
	if errors.As(err, &refused) && refused.reason == api.MoveNotClosed {
		refs.Refs, err = s.refsNow(r, hr)
	}
	if err != nil {
		return err
	}
	tips, err := s.index.HomeTips(ctx, repo)
	if err != nil {
		return err
	}
	had := map[string]string{}
	for _, tip := range tips {
		if _, upstream := upstreamBranch(tip.Name); !upstream && tip.GoneAt.IsZero() {
			had[tip.Name] = tip.Commit
		}
	}
	s.writeJSON(w, http.StatusOK, s.arriving(repo, refs.Refs, s.walkHeld(r, hr.repo)).loose(s.now, hr.guards, had))
	return nil
}

// refsNow is returnRefs that accepts no commit of the home.
func (s *Server) refsNow(r *http.Request, hr *homeRead) ([]api.Ref, error) {
	was, err := s.index.HomeRefs(r.Context(), hr.repo.String())
	if err != nil {
		return nil, err
	}
	refs, err := hr.h.list(r.Context(), hr.repo.String())
	if err != nil {
		return nil, err
	}
	for _, ref := range refs {
		if !refname.Valid(ref.Name) || !lowerHex(ref.Commit, 40, 40) {
			return nil, &homeError{code: api.CodeHomeUnavailable, home: hr.h.name, reason: homeFailed}
		}
	}
	return refs, s.keptBy(r, hr, was, refs)
}

// lastReturn is the last list of the closed home, which this server can open with: it has all of the list, and no guarded ref
// goes back.
func (s *Server) lastReturn(r *http.Request, hr *homeRead) (api.LastHome, error) {
	ctx, repo := r.Context(), hr.repo.String()
	was, err := s.index.HomeRefs(ctx, repo)
	if err != nil {
		return api.LastHome{}, err
	}
	last, err := hr.last(ctx)
	if err == nil {
		err = s.allProven(ctx, repo, hr.h.name, last.Refs)
	}
	if err == nil {
		err = s.keptBy(r, hr, was, last.Refs)
	}
	return last, err
}

// markedReturn is lastReturn for an open with the mark, and with the guards that hold as long as the mark does.
func (s *Server) markedReturn(r *http.Request, hr *homeRead) (last api.LastHome, mark string, err error) {
	if mark, err = s.index.MarkHome(r.Context(), hr.repo.String(), hr.id); err != nil {
		return last, "", err
	}
	row, err := s.index.Repo(r.Context(), hr.repo.Path)
	if err != nil {
		return last, "", err
	}
	if row.HomeID != hr.id || row.Guards == nil {
		return last, "", meta.ErrHomeChanged
	}
	hr.guards = *row.Guards
	last, err = s.lastReturn(r, hr)
	return last, mark, err
}

// returnRefs is homeRefs for a way back. A guarded ref that is gone stops it too, and the refusal names all of the refs.
func (s *Server) returnRefs(r *http.Request, hr *homeRead) ([]api.Ref, error) {
	was, refs, err := s.readHomeRefs(r, hr)
	var refused *homeRefRefused
	if err != nil && !errors.As(err, &refused) {
		return nil, err
	}
	if err == nil {
		for _, ref := range refs {
			if was[ref.Name] != "" {
				was[ref.Name] = ref.Commit
			}
		}
	}
	if kept := s.keptBy(r, hr, was, refs); kept != nil {
		return nil, kept
	}
	return refs, err
}

func (s *Server) keptBy(r *http.Request, hr *homeRead, accepted map[string]string, refs []api.Ref) error {
	had := make(map[string][]string, len(accepted))
	for name, commit := range accepted {
		if _, upstream := upstreamBranch(name); !upstream {
			had[name] = []string{commit}
		}
	}
	err := s.arriving(hr.repo.String(), refs, func(ref api.Ref, old string) (string, error) { return s.descendsFrom(r, hr, ref, old) }).guarded(hr.h.name, hr.guards, had)
	var refused *moveRefused
	if errors.As(err, &refused) && refused.back != nil {
		return s.lastSeen(r.Context(), hr.repo.String(), refused)
	}
	return err
}

// lastSeen adds what this server recorded of the refs that are gone.
func (s *Server) lastSeen(ctx context.Context, repo string, refused *moveRefused) error {
	gone := map[string]int{}
	for i, ref := range refused.back {
		if ref.To == "" {
			gone[ref.Name] = i
		}
	}
	if len(gone) == 0 {
		return refused
	}
	tips, err := s.index.HomeTips(ctx, repo, slices.Collect(maps.Keys(gone))...)
	if err != nil {
		return err
	}
	for _, tip := range tips {
		back := &refused.back[gone[tip.Name]]
		back.Last, back.SeenAt = tip.Commit, &tip.SeenAt
	}
	return refused
}

// backOfPeer takes the refs of a refusal of another server. It drops the commands, which an operator would run, and each ref that is
// no ref.
func backOfPeer(refs []api.RefBack) (out []api.RefBack) {
	for _, ref := range refs[:min(len(refs), maxBack)] {
		known := slices.Contains([]string{homeGone, homeFixed, homeNotDescended, homeUnproven}, ref.Reason)
		if known && refname.Valid(ref.Name) && lowerHex(ref.From, 40, 40) && (ref.To == "" || lowerHex(ref.To, 40, 40)) {
			out = append(out, api.RefBack{Name: ref.Name, From: ref.From, To: ref.To, Reason: ref.Reason})
		}
	}
	return out
}

// openingCopy is the open that ends the move of row to a closed copy.
func (s *Server) openingCopy(ctx context.Context, row meta.Repo) (*homePeer, api.OpenHomeCopy, error) {
	h := s.homes.byName[row.Home]
	if h == nil {
		return nil, api.OpenHomeCopy{}, &moveRefused{reason: api.MoveUnknownHome, home: row.Home}
	}
	mine, err := s.openingHome(ctx, repos.Text(row.Path), row.HomeID)
	open := api.OpenHomeCopy{HomeID: row.Opening.ClosedID, NextID: row.Opening.NextID, Generation: mine.Generation, Rules: rulesView(mine.Rules), Guards: api.HomeGuards(row.Opening.Guards), Refs: make([]api.Ref, len(mine.Refs))}
	for i, ref := range mine.Refs {
		open.Refs[i] = refView(ref)
	}
	return h, open, err
}
