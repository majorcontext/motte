package server

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/land"
	"github.com/majorcontext/motte/internal/refname"
	"github.com/majorcontext/motte/internal/store"
	"github.com/majorcontext/motte/internal/typeid"
	"github.com/majorcontext/motte/meta"
)

const (
	// maxRefRange is the most new commits that one write of a numbered ref numbers.
	maxRefRange = 100000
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
	c, err := land.ParseCommit(data)
	if err != nil {
		return nil, err
	}
	return c.Parents, nil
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
	patterns, err := s.index.ProtectedRefs(ctx, repo)
	return slices.ContainsFunc(patterns, func(p string) bool { return refname.Match(p, ref) }), err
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
// is larger than meta.InlinePositions goes to the staging table first, in pages.
func (s *Server) numbering(ctx context.Context, repo, ref, after string, shas []string) (meta.Numbering, error) {
	if len(shas) <= meta.InlinePositions {
		return meta.Numbering{After: after, Shas: shas}, nil
	}
	stage := typeid.New("stg")
	now := s.events.Clock.Now()
	for i := 0; i < len(shas); i += meta.InlinePositions {
		page := shas[i:min(i+meta.InlinePositions, len(shas))]
		if err := s.index.StagePositions(ctx, repo, ref, stage, int64(i+1), page, now); err != nil {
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
		return meta.Numbering{Branch: branch}, err
	}
	cur, err := s.index.Ref(ctx, repo, w.Name)
	if errors.Is(err, meta.ErrNotFound) || err == nil && (w.ByCommit && cur.Commit != w.Old || !w.ByCommit && cur.Generation != w.Expect) {
		return meta.Numbering{}, nil
	}
	if err != nil {
		return meta.Numbering{}, err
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
