package server

import (
	"context"
	"errors"
	"net/http"
	"slices"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/repos"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/meta"
)

// passCopy sends what the refs of here reach and the closed copy has not proven. It writes no ref there: the copy gets
// all of them when it opens. A send starts only from commits that the copy has proven, because a commit that the copy
// holds can lack an object that it reaches.
func (st *homeStep) passCopy(ctx context.Context, withoutUpstream bool) (out api.HomeMovePass, err error) {
	p, _, err := st.newPass(ctx, withoutUpstream)
	if err != nil {
		return out, err
	}
	out.Refs = len(p.here)
	hr := &homeRead{h: p.h, id: st.closed, repo: p.path, wait: p.h.patience()}
	defer hr.wait.Stop()
	last, err := p.lastOfCopy(ctx, hr)
	if err != nil {
		return out, err
	}
	asked, err := p.askedOf(ctx, hr.key(), last)
	if err != nil {
		return out, err
	}
	sent := map[string]bool{}
	for len(asked) > 0 {
		var proof api.HomeCopyProof
		if err := p.h.call(ctx, p.repo, "prove", moveOnBehalf(), func(ctx context.Context, cl *client.Client) (err error) {
			proof, err = cl.ProveHomeCopy(ctx, api.ProveHomeCopy{HomeID: st.closed, Commits: asked})
			return err
		}); err != nil {
			return out, p.noRepo(err)
		}
		if proof.Left == 0 {
			break
		}
		send := proof.Lacks
		if b := proof.Broken; b != nil {
			// A commit that went there whole and lacks the same object still is no work for another send.
			if b.Malformed || sent[b.Commit+b.Object] {
				return out, &moveRefused{reason: api.MoveCopyBroken, home: p.h.name, want: b.Commit, at: b.Object}
			}
			sent[b.Commit+b.Object] = true
			send = []string{b.Commit}
		}
		for _, commit := range send {
			err := p.sendWhole(ctx, hr, commit, proof.Proven)
			var pushing *homeError
			if errors.As(err, &pushing) && pushing.code == api.CodeHomePushing {
				out.Pushing = commit
				return out, nil
			}
			if err != nil {
				return out, err
			}
			out.Set++
		}
		select {
		case <-hr.wait.C:
			return out, nil
		default:
		}
	}
	out.Complete = true
	return out, nil
}

// lastOfCopy reads the last list of the closed copy of the move. The copy can have opened and closed since the start.
func (p *refsPass) lastOfCopy(ctx context.Context, hr *homeRead) (api.LastHome, error) {
	last, err := hr.last(ctx)
	if err == nil && last.HomeID != p.closed {
		err = &moveRefused{reason: api.MoveCopyChanged, home: p.h.name}
	}
	return last, p.noRepo(err)
}

// askedOf are the commits that the copy must prove, in the order in which a send starts from them: the newest one that a send
// brought, the refs of here with main first, and the last refs of the copy, which most of the refs of here descend from.
func (p *refsPass) askedOf(ctx context.Context, key string, last api.LastHome) ([]string, error) {
	var asked []string
	if brought := p.h.starts(key); len(brought) > 0 {
		asked = append(asked, brought[len(brought)-1].String())
	}
	if main := p.here["main"]; main != "" {
		asked = append(asked, main)
	}
	for _, commit := range p.here {
		asked = append(asked, commit)
	}
	var old []string
	for _, ref := range last.Refs {
		if _, upstream := upstreamBranch(ref.Name); !upstream {
			old = append(old, ref.Commit)
		}
	}
	names, err := storedSHAs(old)
	if err != nil {
		return nil, err
	}
	held, err := p.s.objects.Has(ctx, p.path, names)
	if err != nil {
		return nil, err
	}
	for i, ok := range held {
		if ok {
			asked = append(asked, old[i])
		}
	}
	seen := make(map[string]bool, len(asked))
	return slices.DeleteFunc(asked, func(commit string) bool {
		again := seen[commit]
		seen[commit] = true
		return again
	}), nil
}

// sendWhole sends commit with all that it reaches and proven does not.
func (p *refsPass) sendWhole(ctx context.Context, hr *homeRead, commit string, proven []string) error {
	if err := p.s.drainBefore(ctx, p.repo, commit); err != nil {
		return err
	}
	want, err := gitpack.ParseSHA(commit)
	if err != nil {
		return err
	}
	from, err := storedSHAs(proven)
	if err != nil {
		return err
	}
	push := &commitPush{h: p.h, repo: p.repo, key: hr.key(), proven: true, have: from}
	err = p.h.join(ctx, &p.h.pushes, "push", hr.key(), hr.wait, want, func() error { return nil }, func() error { return p.s.runPush(push, p.path, want, moveOnBehalf()) })
	if errors.Is(err, store.ErrTooLarge) {
		return &moveRefused{reason: api.MoveHistoryLarge, home: p.h.name}
	}
	return err
}

// openCopy opens the closed copy at h as the home, or with check says whether it would open now.
func (h *homePeer) openCopy(ctx context.Context, repo string, open api.OpenHomeCopy) (out api.HomeOpenCheck, err error) {
	op := "open"
	if open.Check {
		op = "check_open"
	}
	older := false
	err = h.call(ctx, repo, op, moveOnBehalf(), func(ctx context.Context, cl *client.Client) (err error) {
		out, err = cl.OpenHomeCopy(ctx, open)
		var answer *client.Error
		older = errors.As(err, &answer) && answer.Status == http.StatusBadRequest
		return err
	})
	var refused *moveRefused
	switch {
	case older:
		// A release without the guards does not know the field. It would open without the check.
		return out, &moveRefused{reason: api.MoveHomeOlder, home: h.name}
	case errors.As(err, &refused):
		for i := range refused.back {
			ref := &refused.back[i]
			ref.Accept = acceptCommand(repo, ref.Name, ref.From, ref.To)
		}
	}
	out.Refs = append([]api.RefBack{}, backOfPeer(out.Refs)...)
	return out, err
}

// openHomeMove ends a move to a closed copy after the switch: the copy opens with the refs and the rules of here, and then
// this server follows it. Each step can repeat.
func (s *Server) openHomeMove(w http.ResponseWriter, r *http.Request, _ call) error {
	ctx, path := r.Context(), r.PathValue("path")
	row, err := s.index.Repo(ctx, path)
	switch {
	case err != nil:
		return err
	case row.Home == "":
		return &moveRefused{reason: api.MoveHomeHere}
	case row.Opening == nil:
		w.WriteHeader(http.StatusNoContent)
		return nil
	}
	h, open, err := s.openingCopy(ctx, row)
	if err != nil {
		return err
	}
	repo := repos.Text(path)
	if _, err := h.openCopy(ctx, repo, open); err != nil {
		return err
	}
	if err := s.index.FinishOpen(ctx, repo, row.HomeID); err != nil {
		return err
	}
	s.notify()
	w.WriteHeader(http.StatusNoContent)
	return nil
}

// openingHome is what the home of repo gets when it opens. Upstream tips are no part of a move.
func (s *Server) openingHome(ctx context.Context, repo, homeID string) (meta.ClosedHome, error) {
	mine, err := s.index.OpeningHome(ctx, repo, homeID)
	mine.Refs = slices.DeleteFunc(mine.Refs, func(ref meta.Ref) bool { _, upstream := upstreamBranch(ref.Name); return upstream })
	return mine, err
}

// openingError is a call for the home of a repository whose closed copy there did not open yet.
type openingError struct {
	*homeError
	homeID string
}

func (e *openingError) Unwrap() error { return e.homeError }

// openingRefs are the refs of a repository whose home did not open yet, when err says that. Nobody writes them until the
// open, so the ones of here are right.
func (s *Server) openingRefs(ctx context.Context, c call, err error) ([]api.Ref, error) {
	var opening *openingError
	if c.fromServer() || !errors.As(err, &opening) {
		return nil, err
	}
	mine, err := s.openingHome(ctx, c.repo.String(), opening.homeID)
	if err != nil {
		return nil, err
	}
	refs := make([]api.Ref, len(mine.Refs))
	for i, ref := range mine.Refs {
		refs[i] = refView(ref)
	}
	return refs, nil
}
