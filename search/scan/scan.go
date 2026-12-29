package scan

import (
	"context"

	"go.majorcontext.com/motte/search"
)

type Index struct {
	tree search.Tree
}

func New(tree search.Tree) *Index { return &Index{tree: tree} }

func (x *Index) Candidates(ctx context.Context, tree string, q *search.Query) (search.Stream, error) {
	in, err := x.tree.Files(ctx, tree)
	if err != nil {
		return nil, err
	}
	return &stream{in: in, q: q}, nil
}

type stream struct {
	in  search.Stream
	q   *search.Query
	out []search.Candidate
}

func (s *stream) Close() { s.in.Close() }

func (s *stream) Next(ctx context.Context) ([]search.Candidate, error) {
	for {
		w, err := s.in.Next(ctx)
		if err != nil || len(w) == 0 {
			return nil, err
		}
		s.out = s.out[:0]
		for _, c := range w {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if s.q.Wants(c.Path) {
				c.Unsearched = c.Unsearched || c.Size > search.MaxFileBytes
				s.out = append(s.out, c)
			}
		}
		if len(s.out) > 0 {
			return s.out, nil
		}
	}
}
