package sqlite_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.majorcontext.com/motte/meta"
	"go.majorcontext.com/motte/meta/sqlite"
)

// TestASwitchSeesAWriteOfAServerWhoseClockIsAhead covers a hold that is over for one server and not for the one that
// moves the repository. A switch that trusted the hold alone would lose the write.
func TestASwitchSeesAWriteOfAServerWhoseClockIsAhead(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s, err := sqlite.Open(ctx, sqlite.Memory)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	const repo = "native:ahead"
	a, b := strings.Repeat("a", 40), strings.Repeat("b", 40)
	err = s.CreateRepo(ctx, meta.Repo{Path: "ahead", Name: "n", Owner: "o1"}, repo, a)
	_, startErr := s.StartMove(ctx, repo, "east", "", "")
	main, refErr := s.Ref(ctx, repo, "main")
	if err := errors.Join(err, startErr, refErr, s.HoldMove(ctx, repo, "run", time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.MergeRef(ctx, repo, "main", main.Generation, b); !errors.Is(err, meta.ErrMoving) {
		t.Fatalf("a write in the hold = %v, want ErrMoving", err)
	}
	ahead := time.Now().Add(2 * time.Hour)
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Until(ahead))
		if _, err := s.MergeRef(ctx, repo, "main", main.Generation, b); err != nil {
			t.Errorf("a write of a server for which the hold is over = %v", err)
		}
	})
	step := meta.MoveStep{Name: "step", Now: time.Now(), Until: ahead}
	if _, err := s.TakeMove(ctx, repo, step); err != nil {
		t.Fatal(err)
	}
	w := meta.HomeSwitch{Repo: repo, Home: "east", Token: "run", Step: step, Refs: []meta.Ref{main}}
	if err := s.SwitchHome(ctx, w, meta.AuditEntry{ID: "e1", Repo: repo}); !errors.Is(err, meta.ErrRefsMoved) {
		t.Errorf("the switch with the list of before the write = %v, want ErrRefsMoved", err)
	}
}
