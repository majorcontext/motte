package server

import (
	"errors"
	"net/http"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/meta"
)

var errMarkBehind = errors.New("server: the commit does not descend from the history mark")

func (s *Server) getHistoryMark(w http.ResponseWriter, r *http.Request, c call) error {
	m, err := s.index.HistoryMark(r.Context(), c.claims.Repo)
	if err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, api.HistoryMark(m))
	return nil
}

// setHistoryMark moves the history mark to a commit that the store holds and proves to descend from the stored mark,
// so the mark never moves back. That the store holds the history of the commit is the attestation of the importer.
func (s *Server) setHistoryMark(w http.ResponseWriter, r *http.Request, c call) error {
	if err := c.ownsRefs(); err != nil {
		return err
	}
	var req api.HistoryMarkRequest
	if err := s.decodeBody(w, r, smallBodyMax, &req); err != nil {
		return err
	}
	if !lowerHex(req.Commit, 40, 40) || req.ExpectCommit != "" && !lowerHex(req.ExpectCommit, 40, 40) || req.ExpectEpoch < 0 {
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
	if _, err := s.objects.Commit(ctx, c.repo, tip, before); err != nil {
		return err
	}
	if req.ExpectCommit != "" && req.ExpectCommit != req.Commit {
		old, err := gitpack.ParseSHA(req.ExpectCommit)
		if err != nil {
			return errBody
		}
		rd, err := s.objects.Reader(ctx, c.repo)
		if err != nil {
			return err
		}
		if err := s.descends(ctx, rd, tip, old, before); errors.Is(err, errUpstreamBehind) {
			return errMarkBehind
		} else if err != nil {
			return err
		}
	}
	expect := meta.HistoryMark{Commit: req.ExpectCommit, Epoch: req.ExpectEpoch}
	if err := s.index.SetHistoryMark(ctx, c.claims.Repo, req.Commit, expect); err != nil {
		return err
	}
	s.writeJSON(w, http.StatusOK, api.HistoryMark{Commit: req.Commit, Epoch: req.ExpectEpoch})
	return nil
}
