package server

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"time"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/gitproto"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const (
	// proofRanges bounds the ranges that the read ahead of a proof reads at one time, so requests keep most of the reads.
	proofRanges = 4
	// proofKept is the time between two commits that a proof stores before its end.
	proofKept = time.Minute
)

func (s *Server) registerHomeReturn(mux *http.ServeMux) {
	for pattern, h := range map[string]func(http.ResponseWriter, *http.Request, call, *homeRead) error{
		"GET /v1/repos/{path}/home-return":        s.getHomeReturn,
		"POST /v1/repos/{path}/home-return/pass":  s.passHomeReturn,
		"POST /v1/repos/{path}/home-return/check": s.checkHomeReturn,
		"POST /v1/repos/{path}/home-return/close": s.closeHomeReturn,
		"POST /v1/repos/{path}/home-return/open":  s.openHomeReturn,
	} {
		s.handle(mux, pattern, func(w http.ResponseWriter, r *http.Request, c call) error {
			hr, err := s.returning(r)
			if err != nil {
				return err
			}
			defer hr.wait.Stop()
			return asMoveRefused(h(w, r, c, hr))
		}, grant.ScopeOperator)
	}
}

// returning is the home of the repository of r, which must be another server.
func (s *Server) returning(r *http.Request) (*homeRead, error) {
	path := r.PathValue("path")
	if !repoPath.MatchString(path) {
		return nil, errBody
	}
	repo := store.Repo{Prefix: repos.Prefix, Path: path}
	row, err := s.index.Repo(r.Context(), path)
	if err != nil {
		return nil, err
	}
	if row.Home == "" {
		return nil, &moveRefused{reason: api.MoveHomeHere}
	}
	if row.Opening != nil {
		return nil, &moveRefused{reason: api.MoveOpening, home: row.Home}
	}
	hr, err := s.homeOf(r.Context(), repo, &meta.HomeElsewhere{Home: row.Home})
	if hr == nil {
		return nil, err
	}
	hr.wait = hr.h.patience()
	return hr, nil
}

// getHomeReturn says which key an operator names at the home to start the move back.
func (s *Server) getHomeReturn(w http.ResponseWriter, r *http.Request, _ call, hr *homeRead) error {
	rules, err := s.index.RefRules(r.Context(), hr.repo.String())
	if err != nil {
		return err
	}
	out := api.HomeReturn{Home: hr.h.name, Kid: hr.h.Signer.Kid, Closed: true, Rules: rulesView(rules)}
	_, err = hr.last(r.Context())
	var refused *moveRefused
	if errors.As(err, &refused) && refused.reason == api.MoveNotClosed {
		out.Closed, err = false, nil
	}
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

// last reads what the home holds for ever once it is closed towards this server.
func (hr *homeRead) last(ctx context.Context) (last api.LastHome, err error) {
	err = hr.h.call(ctx, hr.repo.String(), "last", nil, func(ctx context.Context, cl *client.Client) (err error) {
		last, err = cl.LastHome(ctx)
		return err
	})
	if err != nil {
		return last, err
	}
	seen := make(map[string]bool, len(last.Refs))
	for _, ref := range last.Refs {
		if seen[ref.Name] || !refname.Valid(ref.Name) || !lowerHex(ref.Commit, 40, 40) {
			return last, &homeError{code: api.CodeHomeUnavailable, home: hr.h.name, reason: homeFailed}
		}
		seen[ref.Name] = true
	}
	return last, nil
}

// allProven refuses refs with a commit that this server does not hold with all that it reaches.
func (s *Server) allProven(ctx context.Context, repo, home string, refs []api.Ref) error {
	known, err := s.index.ProvenCommits(ctx, repo)
	if err != nil {
		return err
	}
	for _, ref := range refs {
		if _, upstream := upstreamBranch(ref.Name); upstream {
			continue
		}
		if _, ok := slices.BinarySearch(known, ref.Commit); !ok {
			return &moveRefused{reason: api.MoveNotProven, home: home, ref: ref.Name, want: ref.Commit}
		}
	}
	return nil
}

// closeHomeReturn sends the refs that it proved, so the home closes only with exactly these.
func (s *Server) closeHomeReturn(w http.ResponseWriter, r *http.Request, _ call, hr *homeRead) error {
	var req api.CloseHomeReturn
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	if !moveToken.MatchString(req.Token) {
		return errBody
	}
	refs, err := s.returnRefs(r, hr)
	if err == nil {
		err = s.allProven(r.Context(), hr.repo.String(), hr.h.name, refs)
	}
	if err != nil {
		return err
	}
	if err := hr.h.call(r.Context(), hr.repo.String(), "close", moveOnBehalf(), func(ctx context.Context, cl *client.Client) error {
		return cl.CloseHome(ctx, api.CloseHome{Token: req.Token, Refs: refs})
	}); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (s *Server) openHomeReturn(w http.ResponseWriter, r *http.Request, c call, hr *homeRead) error {
	ctx, repo := r.Context(), hr.repo.String()
	last, mark, err := s.markedReturn(r, hr)
	if err != nil {
		return err
	}
	refs := make([]meta.Ref, len(last.Refs))
	for i, ref := range last.Refs {
		refs[i] = meta.Ref{Name: ref.Name, Commit: ref.Commit}
	}
	if err := s.index.OpenHome(ctx, meta.HomeOpen{Repo: repo, Home: hr.h.name, HomeID: hr.id, Keep: upstreamPrefix, Refs: refs, Rules: meta.RefRules(last.Rules), Generation: last.Generation, Mark: mark},
		meta.RepoAudit(meta.HomeMoveRoute, meta.HomeOpened+" "+hr.h.name, repo, "", operatorActor(c))); err != nil {
		return err
	}
	s.notify()
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// passHomeReturn brings what the refs at the home reach to this server, and proves that all of it is here. It changes no
// ref, at the home or here.
func (s *Server) passHomeReturn(w http.ResponseWriter, r *http.Request, _ call, hr *homeRead) error {
	out, err := s.proveHome(r, hr)
	var wait *homeError
	if err != nil && (!errors.As(err, &wait) || wait.code != api.CodeHomeCopying) {
		return err
	}
	s.writeJSON(w, http.StatusOK, out)
	return nil
}

func (s *Server) proveHome(r *http.Request, hr *homeRead) (out api.HomeReturnPass, err error) {
	ctx := r.Context()
	hr.bring = func(ctx context.Context, sha gitpack.SHA) error {
		return s.waitProven(ctx, hr, []string{sha.String()}, func([]string) {})
	}
	refs, err := s.returnRefs(r, hr)
	if err != nil {
		return out, err
	}
	refs = slices.DeleteFunc(refs, func(ref api.Ref) bool { _, upstream := upstreamBranch(ref.Name); return upstream })
	commits := make([]string, len(refs))
	for i, ref := range refs {
		commits[i] = ref.Commit
	}
	out.Refs = len(refs)
	err = s.waitProven(ctx, hr, commits, func(left []string) {
		out.Proven, out.Complete = out.Refs-len(left), len(left) == 0
	})
	return out, err
}

// waitProven waits until all commits are proven, or until the wait of hr fires. It gives left the ones that are not
// proven yet, before each proof and at the end.
func (s *Server) waitProven(ctx context.Context, hr *homeRead, commits []string, left func([]string)) error {
	for {
		known, err := s.index.ProvenCommits(ctx, hr.repo.String())
		if err != nil {
			return err
		}
		names := slices.DeleteFunc(slices.Clone(commits), func(name string) bool { _, ok := slices.BinarySearch(known, name); return ok })
		if left(names); len(names) == 0 {
			return nil
		}
		slices.Sort(names)
		tips, err := storedSHAs(slices.Compact(names))
		if err != nil {
			return err
		}
		// The proof that runs can be the one of an earlier pass, with other tips.
		if err := hr.h.join(ctx, &hr.h.proofs, "prove", hr.repo.String(), hr.wait, gitpack.SHA{}, func() error { return nil }, func() error { return s.runProof(hr.h, hr.repo, tips) }); err != nil {
			return err
		}
	}
}

// runProof checks that this server holds the commits of tips with all that they reach, copies what it lacks, and stores
// the tips as proven. One runs at a time in the process.
func (s *Server) runProof(h *homePeer, repo store.Repo, tips []gitpack.SHA) error {
	busy := &homeError{code: api.CodeHomeCopying, home: h.name, commit: tips[0].String()}
	if !h.enter(&h.proofs) {
		return busy
	}
	defer func() { <-h.proofs.slots }()
	known, err := s.index.ProvenCommits(h.ctx, repo.String())
	if err != nil {
		return err
	}
	p := &proof{s: s, h: h, repo: repo, kept: h.now(), copied: map[gitpack.SHA]bool{}}
	if p.proven, err = storedSHAs(known); err != nil {
		return err
	}
	if err = p.prove(tips...); err == nil {
		err = s.index.AddProven(h.ctx, repo.String(), shaTexts(tips))
	}
	if h.ctx.Err() != nil {
		return busy
	}
	return err
}

// proof checks commits, and copies from the home what they lack. That this server holds a commit proves nothing, so a
// copy starts only from a proven one. When a copy finds a held commit that it could start from, the proof takes that
// commit first. It is always older than the commit of the copy, so this comes to an end.
type proof struct {
	s    *Server
	h    *homePeer
	repo store.Repo
	// proven are the stored commits, and then the ones that this proof adds, the newest last.
	proven []gitpack.SHA
	kept   time.Time
	copied map[gitpack.SHA]bool
}

func (p *proof) prove(wants ...gitpack.SHA) error {
	ctx := p.h.ctx
	held, err := p.s.objects.Has(ctx, p.repo, wants)
	if err != nil {
		return err
	}
	for i, want := range wants {
		if !held[i] {
			if err := p.copy(&gitproto.BrokenError{Commit: want, Object: want, Err: gitproto.ErrNotFound}); err != nil {
				return err
			}
		}
	}
	for {
		err := p.check(wants, 0)
		var lost *gitproto.BrokenError
		if !errors.As(err, &lost) {
			return err
		}
		if err := p.copy(lost); err != nil {
			return err
		}
	}
}

// check reads what this server holds, and answers *gitproto.BrokenError for the first thing that it lacks. window is the one
// of gitproto.Check.
func (p *proof) check(wants []gitpack.SHA, window int) error {
	rd, err := p.s.objects.Reader(p.h.ctx, p.repo)
	if err != nil {
		return err
	}
	rd = rd.WithRangeSlots(proofRanges, func(context.Context) (func(), error) { return func() {}, nil })
	check := &gitproto.Check{Objects: reader{r: rd, before: func(int64) error { return nil }}, Wants: wants, Proven: p.proven, Most: p.h.limits.HomeHistory, Window: window}
	if err = check.Run(p.h.ctx, p.add); errors.Is(err, gitproto.ErrTooLarge) {
		return &moveRefused{reason: api.MoveHistoryLarge, home: p.h.name}
	}
	return err
}

func (p *proof) add(commit gitpack.SHA) error {
	p.proven = append(p.proven, commit)
	if p.h.now().Sub(p.kept) < proofKept {
		return nil
	}
	p.kept = p.h.now()
	return p.s.index.AddProven(p.h.ctx, p.repo.String(), []string{commit.String()})
}

// copy brings the commit of lost with all that it reaches and no proven commit does.
func (p *proof) copy(lost *gitproto.BrokenError) error {
	bad := &homeError{code: api.CodeHomeUnavailable, home: p.h.name, reason: homeBadContent, commit: lost.Commit.String(), object: lost.Object.String()}
	if p.copied[lost.Commit] || errors.Is(lost, gitproto.ErrMalformed) {
		return bad
	}
	p.copied[lost.Commit] = true
	var start []gitpack.SHA
	for {
		have := append(start, p.proven[max(len(p.proven)-copyHaves+len(start), 0):]...)
		err := p.s.runCopyOf(p.h, &commitCopy{s: p.s, h: p.h, repo: p.repo, want: lost.Commit, have: shaTexts(have), proven: true})
		var older *unprovenError
		var fail *homeError
		switch {
		case errors.Is(err, store.ErrNotFound), errors.As(err, &fail) && fail.reason == homeBadContent && fail.object == "":
			return bad
		case !errors.As(err, &older):
			return err
		}
		if start, err = parseSHAs([]string{older.commit}); err != nil {
			return err
		}
		if err := p.prove(start...); err != nil {
			return err
		}
	}
}

// homeRefs are the refs that the home has now, after the check of the guarded ones.
func (s *Server) homeRefs(r *http.Request, hr *homeRead) ([]api.Ref, error) {
	_, refs, err := s.readHomeRefs(r, hr)
	return refs, err
}

// readHomeRefs returns also the accepted commits that it read before the refs. A refusal of a guarded ref comes with both.
func (s *Server) readHomeRefs(r *http.Request, hr *homeRead) (was map[string]string, refs []api.Ref, err error) {
	_, err = s.readHome(r, hr, func(ctx context.Context) (_ map[string]string, err error) {
		was, err = s.index.HomeRefs(ctx, hr.repo.String())
		return was, err
	}, func(ctx context.Context) (_ []api.Ref, err error) {
		refs, err = hr.h.list(ctx, hr.repo.String())
		for i := range refs {
			refs[i].Closed = false
		}
		return refs, err
	})
	if err == nil {
		s.sawRefs(hr, true, refs)
	}
	return was, refs, err
}
