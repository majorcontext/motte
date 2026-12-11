package upperdir_test

import (
	"fmt"
	"path"
	"testing"
	"time"

	"go.majorcontext.com/motte/internal/vfs/upperdir"
	"go.majorcontext.com/motte/internal/vfs/upperdir/simkit"
)

// TestScanMatchesOverlayModel runs random edit sequences against a model of the merged view and an upper
// directory built by the overlayfs rules. A wrong Scan loses, keeps or invents a file of the merged view.
func TestScanMatchesOverlayModel(t *testing.T) {
	t.Parallel()
	for seed := uint64(0); seed < 400; seed++ {
		s := simkit.New(seed)
		var ops []string
		for range 30 {
			if op := s.Step(); op != "" {
				ops = append(ops, op)
				if err := s.Check(); err != nil {
					t.Fatalf("seed %d after %v: %v", seed, ops, err)
				}
			}
		}
	}
}

type stamper struct {
	up   *upperdir.MemFS
	seen map[string]string
	tick int64
}

// bump gives each upper entry that changed since the last call a new change time and inode number, as the
// kernel does, and does the same for the directory above an entry that appeared, went or changed.
func (s *stamper) bump() {
	if s.seen == nil {
		s.seen = map[string]string{}
	}
	now := map[string]string{}
	touched := map[string]bool{}
	for _, p := range s.up.Paths() {
		n, _ := s.up.Get(p)
		n.Ctime, n.Ino = 0, 0
		now[p] = fmt.Sprintf("%+v", n)
		if s.seen[p] != now[p] {
			touched[p], touched[path.Dir(p)] = true, true
		}
	}
	for p := range s.seen {
		if _, ok := now[p]; !ok {
			touched[path.Dir(p)] = true
		}
	}
	for p := range touched {
		if n, ok := s.up.Get(p); ok {
			s.tick++
			n.Ctime, n.Ino = s.tick, uint64(s.tick)
			s.up.Put(p, n)
		}
	}
	s.seen = now
}

// TestRelativeAppliedToTheOldTreeGivesTheMergedView runs random edit sequences, reads the walk of one state,
// edits on, and requires that the relative list applied to the files of the first state gives the merged
// view of the second. A wrong list loses a change, or keeps a file that is gone.
func TestRelativeAppliedToTheOldTreeGivesTheMergedView(t *testing.T) {
	t.Parallel()
	now := func() time.Time { return time.Unix(1000, 0) }
	given, refused := 0, 0
	for seed := uint64(0); seed < 600; seed++ {
		s := simkit.New(seed)
		st := &stamper{up: s.Up}
		for range 20 {
			s.Step()
			st.bump()
		}
		first, _, err := upperdir.ScanStableWalk(t.Context(), s.Up, "", s.Lower, now, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		prev, tree, files := upperdir.NewState(first), s.Tree(), s.Merged()
		var ops []string
		for range 1 + int(seed%8) {
			if op := s.Step(); op != "" {
				ops = append(ops, op)
			}
			st.bump()
		}
		w, _, err := upperdir.ScanStableWalk(t.Context(), s.Up, "", s.Lower, now, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		rel, ok, err := upperdir.Relative(t.Context(), prev, w, s.Lower, tree)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			refused++
			continue
		}
		given++
		if err := s.Apply(files, rel); err != nil || fmt.Sprint(files) != fmt.Sprint(s.Merged()) {
			t.Fatalf("seed %d after %v: %v\napplied %v\nwant    %v\nlist    %+v", seed, ops, err, files, s.Merged(), rel)
		}
	}
	if given < 300 {
		t.Fatalf("the list was given %d times and refused %d times", given, refused)
	}
}
