package main

import (
	"fmt"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/testhook"
)

// TestRepoMovesAgainAfterAStopAtEachCall moves a repository to the home that it came back from, and cuts each call of the run,
// before it arrives and after. Between the switch and the open nobody can push, so a run that stops there must name the
// command that goes on, and that command must work after the end of the permit.
func TestRepoMovesAgainAfterAStopAtEachCall(t *testing.T) {
	t.Parallel()
	r := newMoveRig(t)
	returned := func(r moveRig, n int) string {
		path := r.away(n)
		if code, out, _ := r.record(&moveRun{token: moveToken, back: true}, path); code != 0 {
			r.t.Fatalf("back: exit %d, %s", code, out)
		}
		r.write("native:"+path, "branch")
		return path
	}
	refs := []string{"main", "topic", "branch"}
	path := returned(r, 0)
	code, out, calls := r.record(&moveRun{token: moveToken}, path)
	for _, want := range []string{"east has a closed copy of " + path, "NOBODY CAN PUSH", "opened: the home of " + path + " is east", "3 refs, each as in the open"} {
		if code != 0 || !strings.Contains(out, want) {
			t.Fatalf("move again: exit %d, %s, want %q", code, out, want)
		}
	}
	r.moved(path, refs, homeRules)

	silent := returned(r, 1)
	code, out, _ = r.record(&moveRun{token: moveToken, cut: func(at int) (bool, bool) { return at >= len(calls)-4, false }}, silent)
	if code != 1 || !strings.Contains(out, "Everything of the repository is at this server and reads work, but NOBODY CAN PUSH") {
		t.Errorf("a home that is silent after the switch: exit %d, %s, calls %v", code, out, calls)
	}
	noAnswer := returned(r, 2*len(calls)+2)
	code, out, _ = r.record(&moveRun{token: moveToken, before: func(_ int, call string) { r.dropOpen.Store(call == "POST near open") }}, noAnswer)
	if at, err := r.admin(r.home).Repo(t.Context(), noAnswer); code != 1 || err != nil || at.Home != "" {
		t.Errorf("a home that opens and gives no answer: exit %d, %s, repo %+v, %v", code, out, at, err)
	}
	r.dropOpen.Store(false)
	if code, out := r.run(nil, noAnswer); code != 0 {
		t.Errorf("the run after an open without an answer: exit %d, %s", code, out)
	}
	r.moved(noAnswer, refs, homeRules)
	for n := range calls {
		for _, arrives := range []bool{false, true} {
			if arrives && strings.HasPrefix(calls[n], "GET ") {
				continue
			}
			t.Run(fmt.Sprintf("%d %s arrives %t", n, calls[n], arrives), func(t *testing.T) {
				t.Parallel()
				r := moveRig{t, r.moveServers}
				path := returned(r, 2*n+2+map[bool]int{true: 1}[arrives])
				_, out, _ := r.record(&moveRun{token: moveToken, cut: func(at int) (bool, bool) { return at == n, arrives }}, path)
				_ = testhook.Of(r.near).Meta.HoldMove(t.Context(), "native:"+path, moveToken, 0)
				at, err := r.admin(r.near).Repo(t.Context(), path)
				if err != nil {
					t.Fatal(err)
				}
				if at.Opening != nil {
					if !strings.Contains(out, "motte repo move --to east --no-rollback --key ") {
						t.Errorf("a home that is not open without the command that goes on: %s", out)
					}
					if err := r.admin(r.home).PermitHomeOpen(t.Context(), path, api.PermitHomeOpen{Kid: at.Opening.Kid, HomeID: at.Opening.HomeID}); err != nil {
						t.Error(err)
					}
				}
				if code, out := r.run(nil, path); code != 0 {
					t.Errorf("the run after a stop at call %d, %s, arrived %t: exit %d, %s", n, calls[n], arrives, code, out)
				}
				r.moved(path, refs, homeRules)
			})
		}
	}
}
