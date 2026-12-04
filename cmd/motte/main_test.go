package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/coder/quartz"

	"github.com/majorcontext/motte/testserver"
	"github.com/majorcontext/tools/testcount"
)

func TestMain(m *testing.M) { os.Exit(testcount.Run(m)) }

func TestRepoCreatePrintsThePathOfANewRepository(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	env := map[string]string{"MOTTE_URL": ts.URL, "MOTTE_TOKEN": ts.OperatorGrant(t)}
	run := func(args ...string) (int, string) {
		var out, errOut bytes.Buffer
		code := runRepo(t.Context(), args, func(k string) string { return env[k] }, &out, &errOut)
		return code, out.String() + errOut.String()
	}
	if code, out := run("create", "--owner", "o1", "widgets"); code != 0 || !strings.HasPrefix(out, "repo_") {
		t.Errorf("create: exit %d, %q, want 0 and a repo path", code, out)
	}
	env["MOTTE_TOKEN"] = ts.ReadGrant(t, "native:x")
	if code, _ := run("create", "widgets"); code != 1 {
		t.Errorf("create with a read grant: exit %d, want 1", code)
	}
	if code, _ := run("create"); code != 2 {
		t.Errorf("create with no name: exit %d, want 2", code)
	}
	env["MOTTE_TOKEN"] = ts.OperatorGrant(t)
	_, path := run("create", "gadgets")
	path = strings.TrimSpace(path)
	if code, out := run("delete", path); code != 0 || out != "deleting "+path+"\n" {
		t.Errorf("delete: exit %d, %q, want 0 and deleting", code, out)
	}
	if code, _ := run("delete", "repo_unknown"); code != 1 {
		t.Errorf("delete of an unknown path: exit %d, want 1", code)
	}
	if code, _ := run("delete"); code != 2 {
		t.Errorf("delete with no path: exit %d, want 2", code)
	}
}

func TestRepoDeleteWaitRepeatsUntilTheDeleteHasFinished(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)
	env := map[string]string{"MOTTE_URL": srv.URL, "MOTTE_TOKEN": "t"}
	var out, errOut bytes.Buffer
	clk := quartz.NewMock(t)
	trap := clk.Trap().NewTimer()
	defer trap.Close()
	exit := make(chan int, 1)
	go func() {
		exit <- runRepoDelete(t.Context(), []string{"--wait", "repo_x"}, func(k string) string { return env[k] }, &out, &errOut, clk)
	}()
	for range 2 {
		trap.MustWait(t.Context()).MustRelease(t.Context())
		clk.Advance(repoPollEvery)
	}
	code := <-exit
	if got := out.String(); code != 0 || got != "deleted repo_x\n" || calls.Load() != 3 {
		t.Errorf("delete --wait: exit %d, %q after %d calls (%s), want 0, deleted, 3", code, got, calls.Load(), errOut.String())
	}
}
