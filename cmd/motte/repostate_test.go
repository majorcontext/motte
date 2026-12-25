package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/internal/testhook"
)

// saysState walks a repository through each state that two servers can show, and runs the command that the state names. A
// state that names a wrong command, or that writes, makes an outage worse.
func (r moveRig) saysState(t *testing.T) {
	ctx, near, home := t.Context(), r.admin(r.near), r.admin(r.home)
	says := func(path string, code int, want string) {
		t.Helper()
		got, out, calls := r.record(&moveRun{state: true}, path)
		verdict := out[strings.LastIndex(strings.TrimSpace(out), "\n")+1:]
		if !strings.HasPrefix(verdict, "No server can see that it came back from a backup") {
			t.Errorf("state without the word on a backup: %s", out)
		}
		if got != code || !strings.Contains(out, want) {
			t.Fatalf("state: exit %d, %s, want %d with %q", got, out, code, want)
		}
		for _, call := range calls {
			if !strings.HasPrefix(call, "GET ") {
				t.Errorf("state made the call %s", call)
			}
		}
	}
	stop := func(path, at string, back bool) {
		t.Helper()
		run := &moveRun{token: moveToken, back: back}
		run.cut = func(n int) (bool, bool) { return run.calls[n] == at, false }
		if code, out, _ := r.record(run, path); code != 1 {
			t.Fatalf("a stop at %s: exit %d, %s", at, code, out)
		}
	}
	// free ends the hold of a stop.
	free := func(path string) {
		_ = testhook.Of(r.near).Meta.HoldMove(ctx, "native:"+path, moveToken, 0)
		_ = testhook.Of(r.home).Meta.HoldMove(ctx, "native:"+path, moveToken, 0)
	}
	goOn := func(path string, back bool) {
		t.Helper()
		if code, out, _ := r.record(&moveRun{token: moveToken, back: back}, path); code != 0 {
			t.Fatalf("go on: exit %d, %s", code, out)
		}
	}
	const move, back = "run `motte repo move --to east` again", "run `motte repo move --back`, which opens this server. It stops when a guarded ref would go back. This holds only when neither server came back"
	path := r.repo(950)
	says(path, 0, hereTakes+" "+unlessRestored+"\n")
	stop(path, "POST near switch", false)
	says(path, 1, "The other server takes pushes, and this one has none of its own. A move holds writes")
	free(path)
	says(path, 1, bothTake+" This can be a first move that was cut: "+move)
	goOn(path, false)
	says(path, 0, homeTakes+" This server passes pushes on to east. "+unlessRestored)
	stop(path, "POST near close", true)
	says(path, 1, "No server takes pushes now. A move holds writes")
	free(path)
	says(path, 0, homeTakes+" This server passes pushes on to east. "+unlessRestored)
	stop(path, "POST near open", true)
	says(path, 1, back)
	goOn(path, true)
	says(path, 0, hereTakes+" "+unlessRestored)
	stop(path, "POST near switch", false)
	says(path, 1, "No server takes pushes now. A move holds writes")
	free(path)
	says(path, 0, "The move to east changed nothing here")
	stop(path, "POST near open", false)
	says(path, 1, "so it passes no push on: "+move)
	goOn(path, false)
	says(path, 0, "): its last open replaced refs")
	all, err := home.ReplacedRefs(ctx, path, "")
	if err != nil || len(all.Refs) < 2 || all.Cursor != "" {
		t.Fatalf("replaced refs = %+v, %v, want one whole page", all, err)
	}
	if rest, err := home.ReplacedRefs(ctx, path, all.Refs[0].Kind+"/"+all.Refs[0].Name); err != nil || !slices.Equal(rest.Refs, all.Refs[1:]) {
		t.Errorf("replaced refs after the first = %+v, %v, want %+v", rest, err, all.Refs[1:])
	}

	unknown := func(run *moveRun, want string) {
		t.Helper()
		run.state = true
		if code, out, _ := r.record(run, path); code != 1 || !strings.Contains(out, "I cannot tell: "+want) || strings.Contains(out, "People can work") || strings.Contains(out, "motte repo move") {
			t.Errorf("state that cannot tell: exit %d, %s, want %q", code, out, want)
		}
	}
	for _, call := range []string{"GET near home-state", "GET home home-state", "GET near home-return"} {
		run := &moveRun{}
		run.cut = func(n int) (bool, bool) { return run.calls[n] == call, false }
		unknown(run, "")
	}
	answers := func(answer http.HandlerFunc, want string) {
		t.Helper()
		run := &moveRun{answer: answer}
		run.cut = func(n int) (bool, bool) { return run.calls[n] == "GET home home-state", false }
		unknown(run, want)
	}
	answers(http.NotFound, "the other server can run an older release")
	for _, is := range []api.HomeState{{}, {Known: true}, {Known: true, Home: "west"}} {
		is.Server = "https://third.example"
		answers(func(w http.ResponseWriter, _ *http.Request) { _ = json.NewEncoder(w).Encode(is) }, "this server reaches east at ")
	}
	answers(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(api.HomeState{Known: true, Home: "x\nrun this"})
	}, "the other server names a home that this command does not print")
	unknown(&moveRun{before: func(_ int, call string) {
		if call == "GET near home-return" {
			stop(path, "POST near open", true)
		}
	}}, "east says one thing to this server and another one to this command")
	goOn(path, true)
	goOn(path, false)

	cut := r.repo(952)
	stop(cut, "POST near switch", false)
	free(cut)
	if code, out, _ := r.record(&moveRun{state: true, before: func(n int, _ string) {
		if n == 1 {
			if _, err := near.AbandonHomeMove(ctx, cut); err != nil {
				t.Error(err)
			}
		}
	}}, cut); code != 1 || !strings.Contains(out, "I cannot tell: the state changes now. Run this command again") {
		t.Errorf("state while a move is abandoned: exit %d, %s", code, out)
	}

	both := r.repo(951)
	if err := home.PutRepo(ctx, both, api.PutRepoRequest{Name: "n", Owner: "o"}); err != nil {
		t.Fatal(err)
	}
	says(both, 1, bothTake+" No command joins them. Keep both servers closed to people")
	if _, err := home.DeleteRepo(ctx, path); err != nil {
		t.Fatal(err)
	}
	says(path, 1, "Restore the server east from another backup")
	if _, err := near.DeleteRepo(ctx, path); err != nil {
		t.Fatal(err)
	}
	says(path, 1, "A move from here is not possible")
}

// TestStateVerdictOfEachPair goes through each pair of answers that two servers can give.
func TestStateVerdictOfEachPair(t *testing.T) {
	t.Parallel()
	all := []api.HomeState{{}, {Known: true, Home: "east"}, {Known: true, Home: "east", Opening: true}}
	for _, move := range []*api.HomeMove{nil, {Home: "east"}, {Home: "east", Closed: &api.ClosedCopy{}}, {Home: "east", Kid: "k"}} {
		all = append(all, api.HomeState{Known: true, Move: move})
		if move != nil {
			all = append(all, api.HomeState{Known: true, Move: move, Held: true})
		}
	}
	first := func(is api.HomeState) bool {
		return is.Home == "" && is.Move != nil && is.Move.Kid == "" && is.Move.Closed == nil
	}
	for _, near := range all {
		for _, other := range all {
			fine, text := verdict(near, other)
			here, there := near.Known && near.Home == "" && !near.Held, other.Known && other.Home == "" && !other.Held
			who := map[[2]bool]string{{true, true}: "Both servers take pushes. ", {true, false}: "This server takes pushes, ", {false, true}: "The other server takes pushes, ", {}: "No server takes pushes now. "}[[2]bool{here, there}]
			command, held := strings.Contains(text, "run `"), near.Held || other.Held
			row := rowOf(near, other)
			bad := map[string]bool{
				"another writer than the one of the row":  row.who != "" && !strings.HasPrefix(text, row.who),
				"who can push":                            !strings.HasPrefix(text, who),
				"fine without one home that takes pushes": fine && (here == there || held || near.Opening || other.Opening || !near.Known || near.Home != "" && !there),
				"a command in a hold":                     command && held,
				"a command without its condition":         command && !strings.Contains(text, ifRestored),
				"a command for two homes":                 command && here && there && (!first(near) || other.Move != nil),
				"two homes and no word to keep them shut": here && there && !strings.Contains(text, keepClosed),
			}
			for what, is := range bad {
				if is {
					t.Errorf("%s: %+v and %+v: %t, %s", what, near, other, fine, text)
				}
			}
		}
	}
	var table strings.Builder
	table.WriteString("| This server | The other server | Who takes pushes | What to do |\n| --- | --- | --- | --- |\n")
	for _, r := range stateRows {
		fmt.Fprintf(&table, "| %s | %s | %s | %s |\n", r.here, r.there, cmp.Or(r.who, "The command says it."), r.do)
	}
	text, err := os.ReadFile("../../docs/operations.md")
	if err != nil || !strings.Contains(string(text), "\n"+table.String()+"\n") {
		t.Errorf("docs/operations.md, %v, does not have the table of the states:\n%s", err, table.String())
	}
}
