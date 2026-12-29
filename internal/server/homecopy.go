package server

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/gitproto"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const (
	// maxPermit bounds the time in which another server can open a closed repository after the yes of an operator.
	maxPermit = 3600
	// proveWait bounds the wait of one question for a proof. It is less than the time limit of the call.
	proveWait = 2 * time.Second
	// proveLacks bounds the commits of one answer that the copy lacks.
	proveLacks = 256
)

// registerHomeCopy has the routes of a closed copy that another server opens again.
func (s *Server) registerHomeCopy(mux *http.ServeMux) {
	s.handle(mux, "PUT /v1/repos/{path}/home-move/permit", s.permitHomeOpen, grant.ScopeOperator)
	s.handle(mux, "POST /v1/vcs/home/prove", s.proveHomeCopy)
	s.handle(mux, "POST /v1/vcs/home/open", s.openHomeCopy)
}

func (s *Server) permitHomeOpen(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.PermitHomeOpen
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	path := r.PathValue("path")
	if !repoPath.MatchString(path) || req.Kid == "" || req.HomeID == "" || req.Seconds < 0 || req.Seconds > maxPermit {
		return errBody
	}
	repo := repos.Text(path)
	if _, err := s.returnKey(r, req.Kid, repo); err != nil {
		return err
	}
	err := s.index.PermitOpen(r.Context(), meta.HomePermit{Repo: repo, HomeID: req.HomeID, Kid: req.Kid, For: time.Duration(req.Seconds) * time.Second},
		meta.RepoAudit(meta.HomeMoveRoute, meta.HomePermitted+" "+req.Kid, repo, "", operatorActor(c)))
	if err != nil {
		return copyRefused(err)
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// copyRefused is notClosed for a call that names the ID of the closed copy.
func copyRefused(err error) error {
	if errors.Is(err, meta.ErrHomeChanged) {
		return &moveRefused{reason: api.MoveCopyChanged}
	}
	return notClosed(err)
}

// takesObjects lets another server send objects to a repository that is closed towards it, while a permit runs. They
// change no ref, and nothing reads them before the open.
func (s *Server) takesObjects(ctx context.Context, c call) error {
	err := c.ownsRefs()
	if err == nil || !c.fromServer() {
		return err
	}
	_, _, permit := s.index.OpenPermit(ctx, c.repo.String(), c.claims.Kid)
	for _, no := range []error{meta.ErrHomeHere, meta.ErrClosedToOther, meta.ErrNoPermit} {
		if errors.Is(permit, no) {
			return err
		}
	}
	return permit
}

// mayOpen returns the server that the repository of c is closed towards, while a permit runs for the copy with the ID.
func (s *Server) mayOpen(ctx context.Context, c call, homeID string) (string, error) {
	home, id, err := s.index.OpenPermit(ctx, c.repo.String(), c.claims.Kid)
	if err == nil && id != homeID {
		err = meta.ErrHomeChanged
	}
	return home, copyRefused(err)
}

// copyHole is where the last proof of a closed copy ended. from are the last commits that it proved before.
type copyHole struct {
	broken *gitproto.BrokenError
	from   []gitpack.SHA
}

// proveHomeCopy answers from the stored commits, and starts a proof for the ones that are not proven. It writes no
// object: the server that asks has them, and sends what the copy lacks.
func (s *Server) proveHomeCopy(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.ProveHomeCopy
	if err := s.decodeBody(w, r, closeBodyMax, &req); err != nil {
		return err
	}
	asked, err := storedSHAs(req.Commits)
	if err != nil || len(asked) == 0 {
		return errBody
	}
	ctx := r.Context()
	if _, err := s.mayOpen(ctx, c, req.HomeID); err != nil {
		return err
	}
	own := s.homes.own
	wait := own.clock.NewTimer(min(proveWait, own.limits.HomeCall/2), "prove")
	defer wait.Stop()
	for {
		out, held, err := s.provenOf(ctx, c.repo, asked)
		if err != nil {
			return err
		}
		if len(held) == 0 {
			s.writeJSON(w, http.StatusOK, out)
			return nil
		}
		hole, err := s.holeOf(ctx, c.repo)
		if err != nil {
			return err
		}
		if hole != nil {
			out.Lacks, out.Proven = nil, append(shaTexts(hole.from), out.Proven[:min(len(out.Proven), homeHaves/2)]...)
			out.Broken = &api.HomeCopyBroken{Commit: hole.broken.Commit.String(), Object: hole.broken.Object.String(), Malformed: errors.Is(hole.broken, gitproto.ErrMalformed)}
			s.writeJSON(w, http.StatusOK, out)
			return nil
		}
		err = own.join(ctx, &own.proofs, "prove", c.repo.String(), wait, gitpack.SHA{}, func() error { return nil }, func() error { return s.runCopyProof(c.repo, held) })
		var busy *homeError
		if errors.As(err, &busy) && busy.code == api.CodeHomeCopying {
			out.Lacks = nil
			s.writeJSON(w, http.StatusOK, out)
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// provenOf sorts the commits into the proven ones, the ones that the copy lacks and the ones that it only holds.
func (s *Server) provenOf(ctx context.Context, repo store.Repo, asked []gitpack.SHA) (out api.HomeCopyProof, held []gitpack.SHA, err error) {
	known, err := s.index.ProvenCommits(ctx, repo.String())
	if err != nil {
		return out, nil, err
	}
	out.Proven = []string{}
	var left []gitpack.SHA
	for _, sha := range asked {
		if _, ok := slices.BinarySearch(known, sha.String()); !ok {
			left = append(left, sha)
		} else if len(out.Proven) < homeHaves {
			out.Proven = append(out.Proven, sha.String())
		}
	}
	out.Left = len(left)
	has, err := s.objects.Has(ctx, repo, left)
	if err != nil {
		return out, nil, err
	}
	for i, ok := range has {
		if ok {
			held = append(held, left[i])
		} else if len(out.Lacks) < proveLacks {
			out.Lacks = append(out.Lacks, left[i].String())
		}
	}
	return out, held, nil
}

// holeOf takes the hole that the last proof of the repository found. One whose object is here by now is none.
func (s *Server) holeOf(ctx context.Context, repo store.Repo) (*copyHole, error) {
	own := s.homes.own
	own.mu.Lock()
	hole := s.homes.holes[repo.String()]
	delete(s.homes.holes, repo.String())
	own.mu.Unlock()
	if hole == nil || errors.Is(hole.broken, gitproto.ErrMalformed) {
		return hole, nil
	}
	has, err := s.objects.Has(ctx, repo, []gitpack.SHA{hole.broken.Object})
	if err != nil || has[0] {
		return nil, err
	}
	return hole, nil
}

// runCopyProof proves commits of a closed copy. It shares the one place for a proof of the process, and it stops at the
// first hole, which it keeps for the next question.
func (s *Server) runCopyProof(repo store.Repo, tips []gitpack.SHA) error {
	own := s.homes.own
	busy := &homeError{code: api.CodeHomeCopying}
	if !own.enter(&own.proofs) {
		return busy
	}
	defer func() { <-own.proofs.slots }()
	known, err := s.index.ProvenCommits(own.ctx, repo.String())
	if err != nil {
		return err
	}
	p := &proof{s: s, h: own, repo: repo, kept: own.now()}
	if p.proven, err = storedSHAs(known); err != nil {
		return err
	}
	err = p.check(tips, 0)
	var broken *gitproto.BrokenError
	if errors.As(err, &broken) {
		// A step proves nothing of its whole commits when one of them has a hole. Single commits show where a send can start.
		err = p.check(tips, 1)
	}
	switch {
	case err == nil:
		err = s.index.AddProven(own.ctx, repo.String(), shaTexts(tips))
	case errors.As(err, &broken):
		fresh := p.proven[len(known):]
		hole := &copyHole{broken: broken, from: fresh[max(len(fresh)-homeHaves/2, 0):]}
		if err = s.index.AddProven(own.ctx, repo.String(), shaTexts(fresh[max(len(fresh)-1, 0):])); err == nil {
			own.mu.Lock()
			s.homes.holes[repo.String()] = hole
			own.mu.Unlock()
		}
	}
	if own.ctx.Err() != nil {
		return busy
	}
	return err
}

// openHomeCopy takes the key from the grant, so a server opens only a copy that is closed towards it. A repeat of the
// open that ran finds NextID and is no error.
func (s *Server) openHomeCopy(w http.ResponseWriter, r *http.Request, c call) error {
	var req api.OpenHomeCopy
	if err := s.decodeBody(w, r, closeBodyMax, &req); err != nil {
		return err
	}
	if c.actor == nil || req.HomeID == "" || req.Generation < 0 || !req.Check && !moveToken.MatchString(req.NextID) || !validRules(req.Rules) || !validGuards(&req.Guards) {
		return errBody
	}
	refs := make([]meta.Ref, len(req.Refs))
	seen := make(map[string]bool, len(req.Refs))
	for i, ref := range req.Refs {
		if _, upstream := upstreamBranch(ref.Name); upstream || seen[ref.Name] || !refname.Valid(ref.Name) || !lowerHex(ref.Commit, 40, 40) {
			return errBody
		}
		seen[ref.Name] = true
		refs[i] = meta.Ref{Name: ref.Name, Commit: ref.Commit}
	}
	ctx, repo := r.Context(), c.repo.String()
	row, err := s.index.Repo(ctx, c.repo.Path)
	if err != nil {
		return err
	}
	if !req.Check && row.Home == "" && row.HomeID == req.NextID {
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	home, err := s.mayOpen(ctx, c, req.HomeID)
	if err == nil {
		err = s.allProven(ctx, repo, "", req.Refs)
	}
	var check api.HomeOpenCheck
	var mark string
	if err == nil {
		check, mark, err = s.copyArrival(r, c, req)
	}
	if err != nil {
		return err
	}
	if req.Check {
		s.writeJSON(w, http.StatusOK, check)
		return nil
	}
	if err := s.index.OpenHome(ctx, meta.HomeOpen{Repo: repo, Home: home, HomeID: req.HomeID, Kid: c.claims.Kid, NextID: req.NextID, Keep: upstreamPrefix, Refs: refs, Rules: meta.RefRules(req.Rules), Generation: req.Generation, Mark: mark},
		meta.RepoAudit(meta.HomeMoveRoute, meta.HomeReopened, repo, "", *c.actor)); err != nil {
		return copyRefused(err)
	}
	s.notify()
	w.WriteHeader(http.StatusNoContent)
	return nil
}
