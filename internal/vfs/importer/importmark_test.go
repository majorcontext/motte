package importer

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/tools/testcount"
)

// markStore holds every object that it is asked about and keeps one history mark.
type markStore struct {
	packSink
	asked           int
	mark            gitpack.SHA
	epoch           int64
	readErr, putErr error
	puts            int
}

func (s *markStore) Has(_ context.Context, shas []gitpack.SHA) ([]bool, error) {
	s.asked += len(shas)
	out := make([]bool, len(shas))
	for i := range out {
		out[i] = true
	}
	return out, nil
}

func (s *markStore) HistoryMark(context.Context) (gitpack.SHA, int64, error) {
	if s.readErr != nil {
		return gitpack.SHA{}, 0, s.readErr
	}
	return s.mark, s.epoch, nil
}

func (s *markStore) SetHistoryMark(_ context.Context, commit, expect gitpack.SHA, epoch int64) error {
	s.puts++
	if s.putErr == nil && expect == s.mark && epoch == s.epoch {
		s.mark = commit
	}
	return s.putErr
}

// TestImportHistoryAsksOnlyForTheRangesAfterTheMark: with one range for each commit, a second import of a descendant
// tip asks the store only about the new commits and moves the mark; a mark that the clone lacks, a mark that cannot be
// read, and a mark that cannot be stored each leave every range checked and the import successful.
func TestImportHistoryAsksOnlyForTheRangesAfterTheMark(t *testing.T) {
	historyRangeObjects = 3
	t.Cleanup(func() { historyRangeObjects = 150_000 })
	dir := t.TempDir()
	started := false
	commit := func(n int) {
		var in strings.Builder
		for i := range n {
			fmt.Fprintf(&in, "commit refs/heads/m\ncommitter t <t@t> 0 +0000\ndata 1\nc\n")
			if i == 0 && started {
				fmt.Fprintf(&in, "from refs/heads/m^0\n")
			}
			fmt.Fprintf(&in, "M 644 inline f\ndata 2\n%c%c\n", 'a'+i, 'a'+n)
		}
		cmd := testcount.Command(t, "git", "fast-import", "--quiet")
		cmd.Dir, cmd.Stdin = dir, strings.NewReader(in.String())
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("fast-import: %v: %s", err, out)
		}
		started = true
	}
	if err := testcount.Command(t, "git", "init", "-q", "--bare", dir).Run(); err != nil {
		t.Fatal(err)
	}
	commit(3)
	st := &markStore{}
	run := func(wantAsked, wantMarked int, wantOutcome string) gitpack.SHA {
		t.Helper()
		st.asked = 0
		tip, stats, err := ImportHistory(t.Context(), st, "https://fixture.test"+dir, "refs/heads/m", t.Logf)
		if err != nil || st.asked != wantAsked || stats.Marked != wantMarked || stats.Mark != wantOutcome {
			t.Fatalf("import: %v, asked about %d commits, %d ranges marked, outcome %q; want %d, %d, %q", err, st.asked, stats.Marked, stats.Mark, wantAsked, wantMarked, wantOutcome)
		}
		return tip
	}
	first := run(3, 0, MarkNone)
	if st.mark != first {
		t.Fatalf("mark %s after the first import, want the tip %s", st.mark, first)
	}
	commit(2)
	tip := run(2, 3, MarkHit)
	st.mark = gitpack.SHA{1}
	run(5, 0, MarkMissing)
	if st.mark != tip {
		t.Fatalf("mark %s after an import that the clone lacks the mark of, want %s", st.mark, tip)
	}
	for _, c := range []struct {
		err     error
		outcome string
	}{{errors.New("503"), MarkUnread}, {fmt.Errorf("get: %w", client.ErrNotFound), MarkOldServer}} {
		st.readErr, st.puts = c.err, 0
		if run(5, 0, c.outcome); st.puts != 0 {
			t.Fatalf("an import that could not read the mark (%s) stored one", c.outcome)
		}
	}
	st.readErr, st.putErr, st.mark, st.puts = nil, errors.New("409"), first, 0
	if run(2, 3, MarkHit); st.puts != 1 {
		t.Fatalf("%d writes of the mark, want 1 that fails without failing the import", st.puts)
	}
	t.Setenv("TMPDIR", filepath.Join(dir, "absent"))
	if _, stats, err := ImportHistory(t.Context(), st, "https://fixture.test"+dir, "refs/heads/m", t.Logf); err == nil || stats.Mark != MarkUnread {
		t.Fatalf("an import without a temporary directory: %v, outcome %q; want an error and %q", err, stats.Mark, MarkUnread)
	}
}
