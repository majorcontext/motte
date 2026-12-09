package metatest

import (
	"errors"
	"fmt"
	"testing"

	"go.majorcontext.com/motte/meta"
)

var historyMarkCases = []struct {
	name string
	fn   func(*testing.T, meta.Store)
}{
	{"a history mark is a compare and swap on the commit and the epoch", historyMarkSwap},
	{"one racer of many sets a history mark", oneHistoryMarkWins},
}

func markIs(t *testing.T, s meta.Store, repo string, want meta.HistoryMark) {
	t.Helper()
	if got, err := s.HistoryMark(ctx, repo); err != nil || got != want {
		t.Fatalf("history mark of %s = %+v, %v, want %+v", repo, got, err, want)
	}
}

func markConflict(t *testing.T, err error, want meta.HistoryMark) {
	t.Helper()
	var c *meta.HistoryMarkConflict
	if !errors.As(err, &c) || c.Current != want {
		t.Fatalf("error = %v, want a conflict with %+v", err, want)
	}
}

func historyMarkSwap(t *testing.T, s meta.Store) {
	none, a0, b0, a1 := meta.HistoryMark{}, meta.HistoryMark{Commit: commitA}, meta.HistoryMark{Commit: commitB}, meta.HistoryMark{Commit: commitA, Epoch: 1}
	markIs(t, s, repoText, none)
	markConflict(t, s.SetHistoryMark(ctx, repoText, commitA, a0), none)
	ok(t, s.SetHistoryMark(ctx, repoText, commitA, none))
	markConflict(t, s.SetHistoryMark(ctx, repoText, commitB, none), a0)
	ok(t, s.SetHistoryMark(ctx, repoText, commitB, a0))
	markIs(t, s, repoText, b0)
	ok(t, s.InvalidateHistoryMarks(ctx, repoText))
	markIs(t, s, repoText, meta.HistoryMark{Epoch: 1})
	markConflict(t, s.SetHistoryMark(ctx, repoText, commitA, none), meta.HistoryMark{Epoch: 1})
	ok(t, s.SetHistoryMark(ctx, repoText, commitA, meta.HistoryMark{Epoch: 1}))
	markConflict(t, s.SetHistoryMark(ctx, repoText, commitB, a0), a1)
	markIs(t, s, repoText, a1)
	ok(t, s.InvalidateHistoryMarks(ctx, "gh:acme/other"))
	markIs(t, s, "gh:acme/other", meta.HistoryMark{Epoch: 1})
}

func oneHistoryMarkWins(t *testing.T, s meta.Store) {
	isConflict := func(err error) bool { _, is := err.(*meta.HistoryMarkConflict); return is }
	onlyOneWins(t, race(func(i int) error {
		return s.SetHistoryMark(ctx, repoText, fmt.Sprintf("%040x", i), meta.HistoryMark{})
	}), isConflict)
}
