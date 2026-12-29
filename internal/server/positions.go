package server

import (
	"context"
	"errors"
	"slices"
	"time"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/land"
	"go.majorcontext.com/motte/internal/refname"
	"go.majorcontext.com/motte/internal/store"
	"go.majorcontext.com/motte/internal/typeid"
	"go.majorcontext.com/motte/meta"
)

const (
	// maxRefRange is the most new commits that one write of a numbered ref numbers.
	maxRefRange = 100000
	// checkPage is how many commits a check of new commits reads ahead.
	checkPage = 256
	// stagedRetention is the age of a staged row that the prune pass removes.
	stagedRetention = 24 * time.Hour
)

var (
	errMissingObject    = errors.New("server: an object of the range is not stored")
	errRangeTooLarge    = errors.New("server: a ref write numbers too many commits")
	errNotFastForward   = errors.New("server: ref move is not a fast-forward along one-parent commits")
	errPositionsPending = errors.New("server: positions are not written yet")
)

// parentsOf returns the parents of a commit, from the commit graph when a layer holds it. An object that is not a
// commit has no linear history.
func parentsOf(ctx context.Context, rd *store.Reader, sha gitpack.SHA) ([]gitpack.SHA, error) {
	if _, parents, _, ok, err := rd.GraphCommit(ctx, sha); err != nil || ok {
		return parents, err
	}
	t, data, err := rd.Get(ctx, sha)
	if err != nil {
		return nil, err
	}
	if t != gitpack.Commit {
		return nil, errNotFastForward
	}
	parents, ok := store.CommitParents(data)
	if !ok {
		return nil, errNotFastForward
	}
	return parents, nil
}

// chainTo returns the commits after stop up to tip, oldest first. Every commit of the chain has exactly one parent, and
// the chain reaches stop. Any other history is errNotFastForward, and a chain of more than max commits is errRangeTooLarge.
func chainTo(ctx context.Context, rd *store.Reader, tip, stop gitpack.SHA, max int) ([]gitpack.SHA, error) {
	var chain []gitpack.SHA
	for cur := tip; cur != stop; {
		if len(chain) >= max {
			return nil, errRangeTooLarge
		}
		parents, err := parentsOf(ctx, rd, cur)
		if err != nil {
			return nil, err
		}
		if len(parents) != 1 {
			return nil, errNotFastForward
		}
		chain = append(chain, cur)
		cur = parents[0]
	}
	slices.Reverse(chain)
	return chain, nil
}

func shaTexts(in []gitpack.SHA) []string {
	out := make([]string, len(in))
	for i, sha := range in {
		out[i] = sha.String()
	}
	return out
}

// numberedRef reports whether a protected pattern of the repo matches the ref.
func (s *Server) numberedRef(ctx context.Context, repo, ref string) (bool, error) {
	rules, err := s.index.RefRules(ctx, repo)
	return refname.MatchAny(rules.Protected, ref), err
}

// numberingStart reads where the positions of a write to the ref at tip begin. next is the position of the first new
// commit, 0 when the ref is behind and the write assigns none. fresh is set when the ref has no row and its tip is a
// root commit, so the unit numbers the tip as well.
func (s *Server) numberingStart(ctx context.Context, rd *store.Reader, repo, ref string, tip gitpack.SHA) (after string, next int64, fresh bool, err error) {
	top, err := s.index.PositionTop(ctx, repo, ref)
	if err != nil {
		return "", 0, false, err
	}
	switch {
	case top.N > 0 && top.Sha == tip.String():
		return top.Sha, top.N + 1, false, nil
	case top.N > 0:
		return "", 0, false, nil
	}
	parents, err := parentsOf(ctx, rd, tip)
	if err != nil || len(parents) > 0 {
		return "", 0, false, err
	}
	return "", 2, true, nil
}

// numbering returns the unit part that writes the positions of shas, oldest first, after the commit after. A batch that
// is larger than Limits.PositionPage goes to the staging table first, in pages.
func (s *Server) numbering(ctx context.Context, repo, ref, after string, shas []string) (meta.Numbering, error) {
	page := s.limits.PositionPage
	if len(shas) <= page {
		return meta.Numbering{After: after, Shas: shas}, nil
	}
	stage := typeid.New("stg")
	now := s.events.Clock.Now()
	for i := 0; i < len(shas); i += page {
		part := shas[i:min(i+page, len(shas))]
		if err := s.index.StagePositions(ctx, repo, ref, stage, int64(i+1), part, now); err != nil {
			return meta.Numbering{}, err
		}
	}
	return meta.Numbering{After: after, Stage: stage, Count: int64(len(shas))}, nil
}

// numberWrite checks a write of a numbered ref by a merge grant against the linear rule and returns the positions that
// its unit writes. A ref that no pattern matches gets none.
func (s *Server) numberWrite(ctx context.Context, c call, w refWrite) (meta.Numbering, error) {
	repo := c.claims.Repo
	if numbered, err := s.numberedRef(ctx, repo, w.Name); err != nil || !numbered {
		return meta.Numbering{}, err
	}
	next := w.SHA
	if w.ByCommit {
		next = w.New
	}
	switch {
	case w.Remove, w.ByCommit && w.New == "":
		return meta.Numbering{}, errNotFastForward
	case w.ByCommit && w.Old == "", !w.ByCommit && w.Expect == 0:
		if err := s.requireCommit(ctx, c, next); err != nil {
			return meta.Numbering{}, err
		}
		branch, err := s.branchOf(ctx, repo, w.Name, next)
		if err == nil && branch == nil {
			err = s.checkFirst(ctx, c, next)
		}
		return meta.Numbering{Branch: branch}, err
	}
	cur, err := s.index.Ref(ctx, repo, w.Name)
	if errors.Is(err, meta.ErrNotFound) {
		return meta.Numbering{}, s.homeBefore(ctx, repo, &meta.RefConflict{})
	}
	if err != nil {
		return meta.Numbering{}, err
	}
	// The swap does not decide this: another write can move the ref to the expected value first, and no check saw it.
	if w.ByCommit && cur.Commit != w.Old || !w.ByCommit && cur.Generation != w.Expect {
		return meta.Numbering{}, s.homeBefore(ctx, repo, &meta.RefConflict{Current: &cur})
	}
	old, err := gitpack.ParseSHA(cur.Commit)
	if err != nil {
		return meta.Numbering{}, err
	}
	tip, err := gitpack.ParseSHA(next)
	if err != nil || tip == old {
		return meta.Numbering{}, err
	}
	rd, err := s.objects.Reader(ctx, c.repo)
	if err != nil {
		return meta.Numbering{}, err
	}
	chain, err := chainTo(ctx, rd, tip, old, maxRefRange)
	if err != nil {
		return meta.Numbering{}, missing(err)
	}
	if err := s.checkChain(ctx, rd, old, chain, s.lands.RefuseNames); err != nil {
		return meta.Numbering{}, missing(err)
	}
	after, first, fresh, err := s.numberingStart(ctx, rd, repo, w.Name, old)
	if err != nil || first == 0 {
		return meta.Numbering{}, missing(err)
	}
	shas := shaTexts(chain)
	if fresh {
		shas = append([]string{old.String()}, shas...)
	}
	return s.numbering(ctx, repo, w.Name, after, shas)
}

// checkChain refuses new commits of a numbered ref that a land would refuse for what they hold (see land.Batch.Check). It
// takes its memory from the budget of lands, because a git push holds memory of requests here.
func (s *Server) checkChain(ctx context.Context, rd *store.Reader, base gitpack.SHA, chain []gitpack.SHA, names bool) error {
	res := &reservation{take: func(n int64) (func(), error) { return s.objects.ReserveLand(ctx, n) }}
	defer res.drop()
	if err := res.growLand(0); err != nil {
		return err
	}
	batch := land.NewBatch(landSource{rd}, res.growLand, base, nil, land.Options{RefuseNames: names})
	for part := range slices.Chunk(chain, checkPage) {
		rd.Prefetch(ctx, part)
		if err := batch.Check(ctx, base, part); errors.Is(err, land.ErrTooLarge) {
			return errRangeTooLarge
		} else if err != nil {
			return err
		}
		base = part[len(part)-1]
	}
	return nil
}

// checkFirst checks the tip of a new numbered ref for a conflict. The commits below it are not checked: they are the
// history that the repository had before the ref.
func (s *Server) checkFirst(ctx context.Context, c call, tip string) error {
	sha, err := gitpack.ParseSHA(tip)
	if err != nil {
		return err
	}
	rd, err := s.objects.Reader(ctx, c.repo)
	if err != nil {
		return err
	}
	return missing(s.checkChain(ctx, rd, gitpack.SHA{}, []gitpack.SHA{sha}, false))
}

// branchOf finds the numbered ref, other than name, whose rows hold the commit, the smallest name first. It returns nil
// when no numbered ref holds it.
func (s *Server) branchOf(ctx context.Context, repo, name, commit string) (*meta.Branch, error) {
	refs, err := s.index.Refs(ctx, repo)
	if err != nil {
		return nil, err
	}
	for _, r := range refs {
		if r.Name == name {
			continue
		}
		if numbered, err := s.numberedRef(ctx, repo, r.Name); err != nil || !numbered {
			if err != nil {
				return nil, err
			}
			continue
		}
		n, err := s.index.PositionOf(ctx, repo, r.Name, commit)
		if err == nil {
			return &meta.Branch{Ref: r.Name, N: n}, nil
		}
		if !errors.Is(err, meta.ErrNotFound) {
			return nil, err
		}
	}
	return nil, nil
}

// missing turns a read of an object that the repository does not store into errMissingObject.
func missing(err error) error {
	if errors.Is(err, store.ErrNotFound) {
		return errMissingObject
	}
	return err
}

// requireCommit refuses a creation at a commit that the repository does not store.
func (s *Server) requireCommit(ctx context.Context, c call, sha string) error {
	tip, err := gitpack.ParseSHA(sha)
	if err != nil {
		return err
	}
	rd, err := s.objects.Reader(ctx, c.repo)
	if err != nil {
		return err
	}
	_, err = parentsOf(ctx, rd, tip)
	return missing(err)
}
