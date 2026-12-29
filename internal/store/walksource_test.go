package store_test

import (
	"context"
	"encoding/base64"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/store"
)

// spreadHistory writes a default branch of n commits, a few in each of 20 packs, and keeps the packs
// apart, as the packs of real lands are too large to be joined at once.
func spreadHistory(t *testing.T, w *world, n int) []gitpack.SHA {
	t.Helper()
	const packs = 20
	store.SetTailLimits(w.svc, 2*packs, packs)
	objs, shas := commitObjects("m", n)
	groups := make([][]gitpack.Object, packs)
	for i, o := range objs {
		groups[i%packs] = append(groups[i%packs], o)
	}
	for _, g := range groups {
		importCommits(t, w, g)
	}
	return shas
}

func TestAWalkOfABranchTakesTheSharedHistoryFromAKeptWalk(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	main := spreadHistory(t, w, 1100)
	tip := main[1099]
	for gen, kept := range []gitpack.SHA{main[1059], tip} {
		w.svc.KeepWalk(repo, "main", int64(gen), kept)
		w.svc.WaitKept()
	}
	branch := func(base int) gitpack.SHA {
		return extend(t, w, []gitpack.SHA{extend(t, w, []gitpack.SHA{main[base]}, 5000+base, 10)}, 6000+base, 10)
	}
	other := extend(t, w, nil, 7000, 10)
	for _, c := range []struct {
		name  string
		start gitpack.SHA
		packs int
	}{
		{"a branch whose base has a kept walk", branch(1059), 2},
		{"a branch near the tip", branch(1097), 2},
		{"an older commit of the default branch", main[1095], 5},
		{"a history that does not meet the default branch", other, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			full := &markedReads{Store: w.mem, reads: map[string][2]int{}}
			want, err := newService(w, full).CommitWalk(t.Context(), repo, c.start, 1000, 4<<20, nil)
			if err != nil {
				t.Fatal(err)
			}
			near := &markedReads{Store: w.mem, reads: map[string][2]int{}}
			svc := newService(w, near)
			got, err := svc.CommitWalkNear(t.Context(), repo, c.start, 1000, 4<<20, nil, nearTo(tip))
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("the walk near the tip gave %d commits (%v) and not the %d of a full walk", len(got), err, len(want))
			}
			t.Logf("pack reads: %d alone, %d near the tip", full.reads[".pack"][0], near.reads[".pack"][0])
			if near.reads[".pack"][0] > c.packs {
				t.Errorf("the walk near the tip read packs %d times (%d alone), want at most %d", near.reads[".pack"][0], full.reads[".pack"][0], c.packs)
			}
		})
	}
	t.Run("without free memory or tips it reads the packs", func(t *testing.T) { walkWithoutRoom(t, w, main) })
}

func pathKey(r store.Repo) string {
	return "/" + base64.RawURLEncoding.EncodeToString([]byte(r.Path)) + "/"
}

func TestAKeptWalkGivesNoCommitThatTheRepositoryDoesNotGive(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	main := spreadHistory(t, w, 200)
	tip := main[199]
	w.svc.KeepWalk(repo, "main", 1, tip)
	w.svc.WaitKept()
	near := func(r store.Repo, start gitpack.SHA) ([]store.RawCommit, error) {
		return w.cold().CommitWalkNear(t.Context(), r, start, 1000, 4<<20, nil, nearTo(tip))
	}
	names, err := w.mem.List(t.Context(), "", "", 1000)
	if err != nil {
		t.Fatal(err)
	}
	key := names[slices.IndexFunc(names, func(k string) bool { return strings.Contains(k, "/walks/") })]
	kept := w.mem.m[key]

	t.Run("a start that only the kept walk has", func(t *testing.T) {
		foreign := store.Repo{Prefix: repo.Prefix, Path: "repo_y"}
		if _, err := w.svc.PutObjects(t.Context(), foreign, []gitpack.Object{{Type: gitpack.Tree}}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.mem.Create(t.Context(), strings.Replace(key, pathKey(repo), pathKey(foreign), 1), kept); err != nil {
			t.Fatal(err)
		}
		if got, err := near(foreign, main[190]); !errors.Is(err, store.ErrNotFound) {
			t.Errorf("a walk from a commit that the repository lacks: %d commits, %v", len(got), err)
		}
	})
	t.Run("a kept walk with a changed commit", func(t *testing.T) {
		bad := []byte(strings.Replace(string(kept), "m150 ", "m999 ", 1))
		w.mem.m[key] = bad
		got, err := near(repo, main[198])
		if err != nil || len(got) != 199 {
			t.Fatalf("walk: %d commits, %v", len(got), err)
		}
		if d := got[48]; d.SHA != main[150] || gitpack.Hash(gitpack.Commit, d.Data) != d.SHA {
			t.Fatalf("the walk gave the changed commit under the name %s", d.SHA)
		}
	})
}

func nearTo(tips ...gitpack.SHA) *store.Near {
	return &store.Near{Tips: func(context.Context) []gitpack.SHA { return tips }}
}

// walkWithoutRoom checks that a walk never waits for what only a kept walk needs. The walks of main[1059] and main[1099]
// are kept.
func walkWithoutRoom(t *testing.T, w *world, main []gitpack.SHA) {
	bound := int64(4 << 20)
	walk := func(near *store.Near) (got []store.RawCommit, most int64) {
		bound++ // A walk with other bounds is not kept yet.
		got, err := w.cold().CommitWalkNear(t.Context(), repo, main[1059], 999, bound, func(_, footprint int64) error {
			most = max(most, footprint)
			return nil
		}, near)
		if err != nil {
			t.Error(err)
		}
		return got, most
	}
	want, alone := walk(nil)
	for _, free := range []int{0, 1, 2, 3, 4} {
		near, asked := nearTo(main[1099]), 0
		near.Room = func(int64, int64) bool { asked++; return asked <= free }
		if got, most := walk(near); !reflect.DeepEqual(got, want) || most > alone {
			t.Errorf("with room for %d questions the walk gave %d commits and waited for a read of %d bytes, want %d and at most %d", free, len(got), most, len(want), alone)
		}
	}
	// The clock of the world stands still until the test moves it, so only the limit of the search ends the wait.
	if 2*store.WalkSourceTime > client.DefaultBudget/2 {
		t.Errorf("two searches of %s leave a client call of %s too little time for the packs", store.WalkSourceTime, client.DefaultBudget)
	}
	stuck := make(chan struct{})
	done := make(chan []store.RawCommit)
	go func() {
		got, _ := walk(&store.Near{Tips: func(ctx context.Context) []gitpack.SHA { close(stuck); <-ctx.Done(); return nil }})
		done <- got
	}()
	<-stuck
	w.clock.Advance(store.WalkSourceTime).MustWait(t.Context())
	if got := <-done; !reflect.DeepEqual(got, want) {
		t.Errorf("a walk whose tips cannot be read gave %d commits", len(got))
	}
}

func TestAWalkOfAMergeWithAKeptSideReadsAheadOnTheOther(t *testing.T) {
	t.Parallel()
	w := newWorld(t)
	objs, tip := mergedBranches(400)
	native := store.New(w.mem, w.meta, store.WithNativeWrites(func(store.Repo) bool { return true }))
	if _, err := native.PutObjects(t.Context(), repo, objs); err != nil {
		t.Fatal(err)
	}
	side := gitpack.Hash(gitpack.Commit, objs[400].Data)
	w.svc.KeepWalk(repo, "main", 1, side)
	w.svc.WaitKept()
	reads := &npackReads{Store: w.mem}
	got, err := newService(w, reads).CommitWalkNear(t.Context(), repo, tip, 800, 4<<20, nil, nearTo(side))
	if err != nil || len(got) != 800 {
		t.Fatalf("walk: %d commits, %v", len(got), err)
	}
	if n := reads.n.Load(); n > 8 {
		t.Errorf("a walk over a kept and a new side of a merge made %d reads of the native file, want at most 8", n)
	}
}
