package server

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/grant"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const (
	backfillAttempts = 8
	// backfillPages is the most pages of 4096 positions that one pass writes for one ref. The next pass continues.
	backfillPages = 8
	// backfillOwner is added to the instance name, so that a backfill and the land leader of one process exclude each other.
	backfillOwner = "/positions"
)

func (s *Server) registerPositions(mux *http.ServeMux) {
	s.handle(mux, "GET /v1/repos/{repo}/positions/{ref}/{n}", s.getPosition, grant.ScopeRead)
	s.handle(mux, "GET /v1/repos/{repo}/commits/{sha}/position", s.getCommitPosition, grant.ScopeRead)
}

// positionState reads the numbered ref of a lookup. A ref that is absent or that no pattern matches is not found.
// behind is set while the top of the ref is not its tip, so a commit with no row may still get one.
func (s *Server) positionState(ctx context.Context, c call, ref string) (behind bool, err error) {
	if err := c.ownsRefs(); err != nil {
		return false, err
	}
	repo := c.claims.Repo
	if numbered, err := s.numberedRef(ctx, repo, ref); err != nil || !numbered {
		if err == nil {
			err = meta.ErrNotFound
		}
		return false, err
	}
	cur, err := s.index.Ref(ctx, repo, ref)
	if err != nil {
		return false, err
	}
	top, err := s.index.PositionTop(ctx, repo, ref)
	if err != nil || top.Sha == cur.Commit {
		return false, err
	}
	if top.N > 0 {
		return true, nil
	}
	rd, err := s.objects.Reader(ctx, c.repo)
	if err != nil {
		return false, err
	}
	tip, err := gitpack.ParseSHA(cur.Commit)
	if err != nil {
		return false, err
	}
	parents, err := parentsOf(ctx, rd, tip)
	if errors.Is(err, store.ErrNotFound) {
		return true, nil
	}
	return len(parents) > 0, err
}

func (s *Server) branchedFrom(ctx context.Context, repo, ref string) (*api.BranchedFrom, error) {
	b, err := s.index.PositionBranch(ctx, repo, ref)
	if errors.Is(err, meta.ErrNotFound) {
		return nil, nil
	}
	return &api.BranchedFrom{Ref: b.Ref, N: b.N}, err
}

// lookupMissing is the answer for a number or commit that has no row: pending when the ref was behind before the read.
func lookupMissing(behind bool) error {
	if behind {
		return errPositionsPending
	}
	return meta.ErrNotFound
}

func (s *Server) getPosition(w http.ResponseWriter, r *http.Request, c call) error {
	if r.PathValue("repo") != c.claims.Repo {
		return errForbidden
	}
	ref := r.PathValue("ref")
	n, err := strconv.ParseInt(r.PathValue("n"), 10, 64)
	if err != nil || n < 1 || !refname.Valid(ref) {
		return errBody
	}
	behind, err := s.positionState(r.Context(), c, ref)
	if err != nil {
		return err
	}
	sha, err := s.index.CommitAt(r.Context(), c.claims.Repo, ref, n)
	if errors.Is(err, meta.ErrNotFound) {
		return lookupMissing(behind)
	}
	if err != nil {
		return err
	}
	branch, err := s.branchedFrom(r.Context(), c.claims.Repo, ref)
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, api.PositionCommit{SHA: sha, BranchedFrom: branch})
	return nil
}

func (s *Server) getCommitPosition(w http.ResponseWriter, r *http.Request, c call) error {
	if r.PathValue("repo") != c.claims.Repo {
		return errForbidden
	}
	sha, ref := r.PathValue("sha"), r.URL.Query().Get("ref")
	if !lowerHex(sha, 40, 40) || !refname.Valid(ref) {
		return errBody
	}
	behind, err := s.positionState(r.Context(), c, ref)
	if err != nil {
		return err
	}
	n, err := s.index.PositionOf(r.Context(), c.claims.Repo, ref, sha)
	if errors.Is(err, meta.ErrNotFound) {
		return lookupMissing(behind)
	}
	if err != nil {
		return err
	}
	branch, err := s.branchedFrom(r.Context(), c.claims.Repo, ref)
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, api.CommitPosition{N: n, BranchedFrom: branch})
	return nil
}

// sweepPositions backfills every numbered ref that is behind.
func (s *Server) sweepPositions(ctx context.Context) {
	repos, err := s.index.ProtectedRepos(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.logger.ErrorContext(ctx, "position sweep failed", "error", logSafe(err))
		}
		return
	}
	for _, repo := range repos {
		refs, err := s.index.Refs(ctx, repo)
		if err != nil {
			s.logBackfill(ctx, repo, "", err)
			continue
		}
		for _, ref := range refs {
			if ctx.Err() != nil {
				return
			}
			numbered, err := s.numberedRef(ctx, repo, ref.Name)
			if err == nil && numbered {
				err = s.backfill(ctx, repo, ref.Name)
			}
			s.logBackfill(ctx, repo, ref.Name, err)
		}
	}
}

func (s *Server) logBackfill(ctx context.Context, repo, ref string, err error) {
	if err != nil && ctx.Err() == nil && !errors.Is(err, meta.ErrNotFound) {
		s.logger.ErrorContext(ctx, "position backfill failed", "repo", repo, "ref", ref, "error", logSafe(err))
	}
}

// firstParents returns the first-parent chain from tip down to the commit stop, newest first and without stop. found is
// false when the chain ends at its root before stop.
func firstParents(ctx context.Context, rd *store.Reader, tip, stop gitpack.SHA, hasStop bool) (chain []gitpack.SHA, found bool, err error) {
	for cur := tip; ; {
		if hasStop && cur == stop {
			return chain, true, nil
		}
		parents, err := parentsOf(ctx, rd, cur)
		if err != nil {
			return nil, false, err
		}
		chain = append(chain, cur)
		if len(parents) == 0 {
			return chain, false, nil
		}
		cur = parents[0]
	}
}

// backfill numbers the first-parent chain of a numbered ref that is behind, under the land lease of the ref. It appends
// the commits after the stored top in pages, oldest first. When the stored top is not on the chain, it clears the rows
// and numbers from the root. A ref that moved while the pages ran is read again.
func (s *Server) backfill(ctx context.Context, repoText, ref string) (err error) {
	repo, err := store.ParseRepo(repoText)
	if err != nil {
		return err
	}
	owner, now := s.events.Instance+backfillOwner, s.events.Clock.Now()
	if _, err := s.index.AcquireLandLease(ctx, repoText, ref, owner, now, now.Add(s.lands.Lease)); err != nil {
		if errors.Is(err, meta.ErrLeaseHeld) {
			return nil
		}
		return err
	}
	key := meta.LandKey{Repo: repoText, Ref: ref}
	ctx, stop := s.holdLease(ctx, key, owner)
	defer func() {
		stop()
		_ = s.index.ReleaseLandLease(context.WithoutCancel(ctx), repoText, ref, owner)
	}()
	pages := backfillPages
	for range backfillAttempts {
		done, err := s.backfillOnce(ctx, repo, repoText, ref, owner, &pages)
		if err != nil || done || pages <= 0 {
			return err
		}
	}
	return nil
}

// backfillOnce reads the ref and then takes a reader, so that the reader sees the commits that the ref names. It
// appends at most *pages pages, and counts them down.
func (s *Server) backfillOnce(ctx context.Context, repo store.Repo, repoText, ref, owner string, pages *int) (done bool, err error) {
	cur, err := s.index.Ref(ctx, repoText, ref)
	if err != nil {
		return false, err
	}
	rd, err := s.objects.Reader(ctx, repo)
	if err != nil {
		return false, err
	}
	return s.numberChain(ctx, rd, repoText, ref, owner, cur, pages)
}

func (s *Server) numberChain(ctx context.Context, rd *store.Reader, repo, ref, owner string, cur meta.Ref, pages *int) (done bool, err error) {
	top, err := s.index.PositionTop(ctx, repo, ref)
	if err != nil || top.N > 0 && top.Sha == cur.Commit {
		return true, err
	}
	tip, err := gitpack.ParseSHA(cur.Commit)
	if err != nil {
		return false, err
	}
	stop, hasStop := gitpack.SHA{}, top.N > 0
	if hasStop {
		if stop, err = gitpack.ParseSHA(top.Sha); err != nil {
			return false, err
		}
	}
	chain, found, err := firstParents(ctx, rd, tip, stop, hasStop)
	if err != nil {
		return false, err
	}
	after := top.Sha
	if hasStop && !found {
		if cleared, err := s.index.ClearPositions(ctx, repo, ref, owner, s.events.Clock.Now(), cur.Commit, top.Sha); err != nil || !cleared {
			return false, err
		}
		after = ""
	} else if !hasStop && len(chain) == 1 {
		return true, nil
	}
	slices.Reverse(chain)
	shas := shaTexts(chain)
	for len(shas) > 0 && *pages > 0 {
		*pages--
		page := shas[:min(len(shas), s.limits.PositionPage)]
		ok, err := s.index.AppendPositions(ctx, repo, ref, owner, s.events.Clock.Now(), after, page)
		if err != nil || !ok {
			return false, err
		}
		after, shas = page[len(page)-1], shas[len(page):]
	}
	return false, nil
}
