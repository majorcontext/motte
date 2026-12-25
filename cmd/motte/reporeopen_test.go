package main

import (
	"bytes"
	"cmp"
	"fmt"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/testhook"
	"go.majorcontext.com/motte/meta"
)

// TestRepoMovesAgainAfterAStopAtEachCall moves a repository to the home that it came back from, and cuts each write of the
// run after it arrives. A stop at any other call leaves both servers as after the write before it. Between the switch and
// the open nobody can push, so a run that stops there must name the command that goes on, and that command must work after
// the end of the permit.
func TestRepoMovesAgainAfterAStopAtEachCall(t *testing.T) {
	t.Parallel()
	r := newMoveRig(t)
	returned := func(r moveRig, n int) string {
		path := r.away(n)
		ctx, near, home := r.t.Context(), r.admin(r.near), r.admin(r.home)
		_, err := home.StartHomeReturn(ctx, path, r.key.Kid)
		if err == nil {
			_, err = near.PassHomeReturn(ctx, path)
		}
		if err = cmp.Or(err, home.HoldHomeMove(ctx, path, api.HoldHomeMove{Token: moveToken, Seconds: 60})); err == nil {
			err = cmp.Or(near.CloseHomeReturn(ctx, path, moveToken), near.OpenHomeReturn(ctx, path))
		}
		if err != nil {
			r.t.Fatal(err)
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
	noAnswer := returned(r, len(calls)+2)
	code, out, _ = r.record(&moveRun{token: moveToken, before: func(_ int, call string) { r.dropOpen.Store(call == "POST near open") }}, noAnswer)
	if at, err := r.admin(r.home).Repo(t.Context(), noAnswer); code != 1 || err != nil || at.Home != "" {
		t.Errorf("a home that opens and gives no answer: exit %d, %s, repo %+v, %v", code, out, at, err)
	}
	r.dropOpen.Store(false)
	if code, out := r.run(nil, noAnswer); code != 0 {
		t.Errorf("the run after an open without an answer: exit %d, %s", code, out)
	}
	r.moved(noAnswer, refs, homeRules)
	t.Run("a guarded ref that is gone", func(t *testing.T) {
		t.Parallel()
		moveRig{t, r.moveServers}.asksFirst(t, returned(moveRig{t, r.moveServers}, 900))
	})
	t.Run("the state at each stop", func(t *testing.T) {
		t.Parallel()
		moveRig{t, r.moveServers}.saysState(t)
	})
	for n, call := range calls {
		if strings.HasPrefix(call, "GET ") {
			continue
		}
		t.Run(fmt.Sprint(n, " ", call), func(t *testing.T) {
			t.Parallel()
			r := moveRig{t, r.moveServers}
			path := returned(r, n+2)
			_, out, _ := r.record(&moveRun{token: moveToken, cut: func(at int) (bool, bool) { return at == n, true }}, path)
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
				t.Errorf("the run after a stop at call %d, %s: exit %d, %s", n, call, code, out)
			}
			r.moved(path, refs, homeRules)
		})
	}
}

// asksFirst loses main and topic at near. The command must name both before it stops a push, and when only the open finds
// a loss, the first words must be that nobody can push. The commands that it prints must be the ones that help.
func (r moveRig) asksFirst(t *testing.T, path string) {
	near, repo := testhook.Of(r.near).Meta, "native:"+path
	at := map[string]string{}
	for _, name := range []string{"main", "topic"} {
		ref, err := near.Ref(t.Context(), repo, name)
		if err == nil {
			err = near.MergeDeleteRef(t.Context(), repo, name, ref.Generation, meta.WriterMerge, nil)
		}
		if err != nil {
			t.Fatal(err)
		}
		at[name] = ref.Commit
	}
	other := strings.Repeat("1", 40)
	env := map[string]string{"MOTTE_URL": r.home.URL, "MOTTE_TOKEN": r.home.OperatorGrant(t)}
	accept := func(out, from string) {
		t.Helper()
		command := "motte repo accept --from " + from + " --gone -- " + path + " main"
		if !strings.Contains(out, command+"\n") || !strings.Contains(out, "at the server east") {
			t.Fatalf("no command %q in %s", command, out)
		}
		var said bytes.Buffer
		if code := runRepo(t.Context(), strings.Fields(command)[2:], func(k string) string { return env[k] }, &said, &said); code != 0 {
			t.Fatalf("%s: exit %d, %s", command, code, &said)
		}
	}
	code, out, _ := r.record(&moveRun{token: moveToken}, path)
	if code != 1 || strings.Contains(out, "NOBODY CAN PUSH") || !strings.Contains(out, "The repository works as before") {
		t.Fatalf("a guarded ref that is gone: exit %d, %s", code, out)
	}
	accept(out, at["main"])
	code, out, _ = r.record(&moveRun{token: moveToken, before: func(_ int, call string) {
		if call == "POST near open" {
			if err := r.admin(r.home).AcceptHomeRef(t.Context(), path, api.AcceptHomeRef{Ref: "main", From: at["main"], To: other}); err != nil {
				t.Error(err)
			}
		}
	}}, path)
	if code != 1 || !strings.Contains(out, "no guard keeps topic: it was at "+at["topic"]+" and is gone\n") || !strings.Contains(out, "motte repo move: NOBODY CAN PUSH until the copy at east is open") {
		t.Fatalf("a loss that only the open finds: exit %d, %s", code, out)
	}
	accept(out, other)
	if code, out := r.run(nil, path); code != 0 {
		t.Errorf("the run after the accepts: exit %d, %s", code, out)
	}
	r.moved(path, []string{"branch"}, homeRules)
}
