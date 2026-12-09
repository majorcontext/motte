package d1

import (
	"context"

	"go.majorcontext.com/motte/internal/meta/sqlcore"
	"go.majorcontext.com/motte/meta"
)

func (s *Store) HistoryMark(ctx context.Context, repo string) (meta.HistoryMark, error) {
	var m meta.HistoryMark
	var deleted bool
	if err := s.readOne(ctx, "read history mark", []any{&m.Commit, &m.Epoch, &deleted}, sqlcore.ReadHistoryMark, repo); err != nil {
		return meta.HistoryMark{}, err
	}
	return m, nil
}

// SetHistoryMark reads the mark in the batch of the write, so a lost write reports the mark that it lost to.
func (s *Store) SetHistoryMark(ctx context.Context, repo, commit string, expect meta.HistoryMark) error {
	res, err := s.write(ctx, "set history mark",
		Q(sqlcore.SetHistoryMark, repo, commit, expect.Commit, expect.Epoch, micros()),
		Q(sqlcore.ReadHistoryMark, repo))
	if err != nil {
		return err
	}
	if res[0].Changes > 0 {
		return nil
	}
	var cur meta.HistoryMark
	var deleted bool
	if err := scanFirst(res[1].Rows, "set history mark", []any{&cur.Commit, &cur.Epoch, &deleted}); err != nil {
		return err
	}
	if deleted {
		return meta.ErrRepoDeleted
	}
	return &meta.HistoryMarkConflict{Current: cur}
}

func (s *Store) InvalidateHistoryMarks(ctx context.Context, repo string) error {
	res, err := s.write(ctx, "invalidate history mark", Q(sqlcore.InvalidateHistoryMark, repo, micros()))
	if err != nil {
		return err
	}
	if res[0].Changes == 0 {
		return meta.ErrRepoDeleted
	}
	return nil
}
