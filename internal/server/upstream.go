package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/midx"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

const (
	upstreamPrefix   = "refs/upstream/"
	upstreamWalkMax  = 1 << 16
	upstreamAttempts = 3
	// upstreamWalkBytes bounds the set of seen commits and the queue of a walk: an entry of a Go map of 20-byte keys
	// and its queue slot take under 128 bytes.
	upstreamWalkBytes = upstreamWalkMax * 128
)

var (
	errUpstreamBehind = errors.New("server: the commit does not descend from the upstream tip")
	errWalkTooLong    = fmt.Errorf("%w: the walk passed its limit", errUpstreamBehind)
)

// walkGapError is a walk that needs a commit which the store lacks.
type walkGapError struct{ commit gitpack.SHA }

func (e *walkGapError) Error() string {
	return "server: the store lacks the commit " + e.commit.String()
}
func (e *walkGapError) Unwrap() error { return errUpstreamBehind }

func validUpstream(branch string) bool {
	return refname.Valid(branch) && refname.Valid(upstreamPrefix+branch) && !strings.HasPrefix(branch, "refs/")
}

func upstreamBranch(name string) (string, bool) {
	return strings.CutPrefix(name, upstreamPrefix)
}

func (s *Server) getUpstream(w http.ResponseWriter, r *http.Request, c call) error {
	branch := r.PathValue("branch")
	if !validUpstream(branch) {
		return errBody
	}
	ref, err := s.index.Ref(r.Context(), c.claims.Repo, upstreamPrefix+branch)
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, refView(ref))
	return nil
}

// setUpstream records the commit as the upstream tip of a branch. It moves the tip only to a commit that the store
// proves to descend from the tip, so two importers that race, or one that imports an older commit, never move it back.
func (s *Server) setUpstream(w http.ResponseWriter, r *http.Request, c call) error {
	branch := r.PathValue("branch")
	if !validUpstream(branch) {
		return errBody
	}
	if err := c.ownsRefs(); err != nil {
		return err
	}
	var req api.UpstreamRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	if !lowerHex(req.Commit, 40, 40) || req.Replace != "" && !lowerHex(req.Replace, 40, 40) {
		return errBody
	}
	ctx := r.Context()
	tip, err := gitpack.ParseSHA(req.Commit)
	if err != nil {
		return errBody
	}
	const base = reserveRead + upstreamWalkBytes
	release, err := s.reserve(r, base)
	if err != nil {
		return err
	}
	hold := s.holding(r, base, release)
	defer hold.drop()
	before := func(size int64) error { return hold.grow(upstreamWalkBytes + readCost(size, 3)) }
	rd, err := s.objects.Reader(ctx, c.repo)
	if err != nil {
		return err
	}
	if err := s.drainBefore(ctx, c.claims.Repo, req.Commit); err != nil {
		return err
	}
	if _, err := s.objects.Commit(ctx, c.repo, tip, before); err != nil {
		return err
	}
	name := upstreamPrefix + branch
	if req.Replace != "" {
		ref, err := s.index.UpdateRef(ctx, c.claims.Repo, name, req.Replace, req.Commit, meta.WriterImport, nil)
		if err != nil {
			return err
		}
		s.movedUpstream(w, c.claims.Repo, ref)
		return nil
	}
	for attempt := 0; ; attempt++ {
		cur, err := s.index.Ref(ctx, c.claims.Repo, name)
		switch {
		case errors.Is(err, meta.ErrNotFound):
			cur = meta.Ref{}
		case err != nil:
			return err
		}
		if cur.Commit == req.Commit {
			s.writeJSON(w, http.StatusOK, refView(cur))
			return nil
		}
		if cur.Commit != "" {
			old, err := gitpack.ParseSHA(cur.Commit)
			if err != nil {
				return err
			}
			if err := s.descends(ctx, rd, tip, old, before); err != nil {
				return err
			}
		}
		ref, err := s.index.UpdateRef(ctx, c.claims.Repo, name, cur.Commit, req.Commit, meta.WriterImport, nil)
		var conflict *meta.RefConflict
		if errors.As(err, &conflict) && attempt+1 < upstreamAttempts {
			continue
		}
		if err != nil {
			return err
		}
		s.movedUpstream(w, c.claims.Repo, ref)
		return nil
	}
}

func (s *Server) movedUpstream(w http.ResponseWriter, repo string, ref meta.Ref) {
	s.notify()
	s.keepWalk(repo, ref.Name, ref.Generation, ref.Commit)
	s.writeJSON(w, http.StatusOK, refView(ref))
}

// descends walks the parents of tip, from the commit graphs or else from the commit objects, and is nil when it
// reaches old. Each refusal is an errUpstreamBehind. A commit that the store lacks (*walkGapError) and a walk past
// Limits.AncestorWalk commits (errWalkTooLong) prove nothing, so both refuse.
// before reserves the memory of each commit object that the walk reads.
func (s *Server) descends(ctx context.Context, rd *store.Reader, tip, old gitpack.SHA, before func(size int64) error) error {
	seen := map[gitpack.SHA]bool{tip: true}
	queue := []gitpack.SHA{tip}
	var end error = errUpstreamBehind
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		_, parents, _, ok, err := rd.GraphCommit(ctx, cur)
		if err != nil {
			return err
		}
		if !ok {
			kind, body, err := rd.GetSized(ctx, cur, before)
			if errors.Is(err, store.ErrNotFound) {
				return &walkGapError{commit: cur}
			}
			if err != nil {
				return err
			}
			c, ok := midx.ParseCommit(cur, body)
			if kind != gitpack.Commit || !ok {
				return errUpstreamBehind
			}
			parents = parents[:0]
			for _, p := range c.Parents {
				parents = append(parents, gitpack.SHA(p))
			}
		}
		for _, p := range parents {
			if p == old {
				return nil
			}
			if !seen[p] {
				if len(seen) >= s.limits.AncestorWalk {
					end = errWalkTooLong
					continue
				}
				seen[p] = true
				queue = append(queue, p)
			}
		}
	}
	return end
}
