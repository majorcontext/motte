package gitproto

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"go.majorcontext.com/motte/internal/gitpack"
)

func reached(t *testing.T, f *fakeRepo, wants ...gitpack.SHA) []gitpack.SHA {
	t.Helper()
	all, err := (&collector{ctx: t.Context(), objs: f}).collect(wants, nil)
	if err != nil {
		t.Fatal(err)
	}
	return all
}

// TestACheckFindsEachObjectThatIsNotThere covers a hole anywhere below a commit that the repository holds, also after
// steps that proved the history before it, and a step that calls a commit proven with a hole below it.
func TestACheckFindsEachObjectThatIsNotThere(t *testing.T) {
	t.Parallel()
	for seed := uint64(1); seed <= 12; seed++ {
		rng := rand.New(rand.NewPCG(seed, 11))
		f, commits := randomHistory(rng, 40)
		wants := []gitpack.SHA{commits[len(commits)-1], commits[len(commits)-2]}
		whole := maps.Clone(f.objs)
		if err := (&Check{Objects: f, Wants: wants}).Run(t.Context(), func(gitpack.SHA) error { return nil }); err != nil {
			t.Fatalf("seed %d: a whole repository: %v", seed, err)
		}
		for _, gone := range reached(t, f, wants...) {
			f.objs = maps.Clone(whole)
			delete(f.objs, gone)
			var tips []gitpack.SHA
			objs := []Objects{f, graphRepo{f}}[rng.IntN(2)]
			err := (&Check{Objects: objs, Wants: wants, Window: 1 + rng.IntN(5)}).Run(t.Context(), func(sha gitpack.SHA) error { tips = append(tips, sha); return nil })
			var lost *BrokenError
			if !errors.As(err, &lost) || !errors.Is(err, ErrNotFound) || lost.Object != gone {
				t.Fatalf("seed %d: without %s: %v", seed, gone, err)
			}
			f.objs = whole
			if !slices.Contains(reached(t, f, lost.Commit), gone) {
				t.Fatalf("seed %d: %s does not reach %s", seed, lost.Commit, gone)
			}
			if len(tips) > 0 && slices.Contains(reached(t, f, tips...), gone) {
				t.Fatalf("seed %d: a step proved a commit that reaches %s", seed, gone)
			}
			if err := (&Check{Objects: f, Wants: wants, Proven: tips}).Run(t.Context(), func(gitpack.SHA) error { return nil }); err != nil {
				t.Fatalf("seed %d: after the repair of %s: %v", seed, gone, err)
			}
		}
	}
}

// looked records what a check read or looked up.
type looked struct {
	*fakeRepo
	at map[gitpack.SHA]bool
}

func (l looked) Get(ctx context.Context, sha gitpack.SHA) (gitpack.Type, []byte, error) {
	l.at[sha] = true
	return l.fakeRepo.Get(ctx, sha)
}

func (l looked) Has(ctx context.Context, shas []gitpack.SHA) ([]bool, error) {
	for _, sha := range shas {
		l.at[sha] = true
	}
	return l.fakeRepo.Has(ctx, shas)
}

// TestACommitThatAStepProvesHasAllThatItReaches stops a check of a history with merges and several roots at each step,
// and covers a step that proves a commit before all that it reaches was looked at.
func TestACommitThatAStepProvesHasAllThatItReaches(t *testing.T) {
	t.Parallel()
	for seed := uint64(1); seed <= 20; seed++ {
		f, commits := randomHistory(rand.New(rand.NewPCG(seed, 5)), 30)
		wants, stop, whole := commits[len(commits)-3:], errors.New("stop"), len(reached(t, f, commits[len(commits)-3:]...))
		seen := map[gitpack.SHA]bool{}
		var proven []gitpack.SHA
		for {
			l := looked{f, map[gitpack.SHA]bool{}}
			err := (&Check{Objects: l, Wants: wants, Proven: proven, Window: 2}).Run(t.Context(), func(sha gitpack.SHA) error { proven = append(proven, sha); return stop })
			maps.Copy(seen, l.at)
			if err == nil {
				break
			}
			if !errors.Is(err, stop) {
				t.Fatal(err)
			}
			for _, sha := range reached(t, f, proven...) {
				if !seen[sha] {
					t.Fatalf("seed %d: step %d proved %s, and no step looked at %s", seed, len(proven), proven[len(proven)-1], sha)
				}
			}
		}
		if len(seen) != whole || len(proven) < 2 {
			t.Fatalf("seed %d: %d steps looked at %d objects of %d", seed, len(proven), len(seen), whole)
		}
	}
}

// TestACheckFollowsADirectoryThatAFileNamedBefore covers a tree that a file entry names first. The check does not read
// it there, so it proves nothing for the directory of a later commit.
func TestACheckFollowsADirectoryThatAFileNamedBefore(t *testing.T) {
	t.Parallel()
	f := &fakeRepo{objs: map[gitpack.SHA]gitpack.Object{}}
	put := func(kind gitpack.Type, text string) gitpack.SHA {
		sha := gitpack.Hash(kind, []byte(text))
		f.objs[sha] = gitpack.Object{Type: kind, Data: []byte(text)}
		return sha
	}
	missing := gitpack.Hash(gitpack.Blob, []byte("missing"))
	sub := put(gitpack.Tree, "100644 f\x00"+string(missing[:]))
	first := put(gitpack.Commit, fmt.Sprintf("tree %s\n\nfirst\n", put(gitpack.Tree, "100644 a\x00"+string(sub[:]))))
	second := put(gitpack.Commit, fmt.Sprintf("tree %s\nparent %s\n\nsecond\n", put(gitpack.Tree, "40000 a\x00"+string(sub[:])), first))
	for _, window := range []int{1, 2} {
		var proven []gitpack.SHA
		err := (&Check{Objects: f, Wants: []gitpack.SHA{second}, Window: window}).Run(t.Context(), func(sha gitpack.SHA) error { proven = append(proven, sha); return nil })
		var lost *BrokenError
		if !errors.As(err, &lost) || lost.Object != missing || lost.Commit != second || slices.Contains(proven, second) {
			t.Errorf("window %d: %v, proven %v", window, err, proven)
		}
	}
}
