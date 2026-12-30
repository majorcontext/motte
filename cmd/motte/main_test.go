package main

import (
	"bytes"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/coder/quartz"

	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/signing"
	"go.majorcontext.com/motte/testserver"
	"go.majorcontext.com/tools/testcount"
)

func TestMain(m *testing.M) {
	clientOptions = []client.Option{client.WithBudget(0)}
	os.Exit(testcount.Run(m))
}

// Catches a server that serves without the limit of a stop of the world.
func TestTheServerLimitsAStopOfTheWorld(t *testing.T) {
	t.Parallel()
	n := 0
	if err := run(slog.New(slog.DiscardHandler), func(string) string { return "" }, func() { n++ }); err == nil || n != 1 {
		t.Errorf("without a configuration: error %v, the limit was started %d times", err, n)
	}
}

func TestTheServerDoesNotStartWithoutItsMetricsListener(t *testing.T) {
	t.Parallel()
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()
	key, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	env := map[string]string{"MOTTE_META": "sqlite", "MOTTE_SQLITE_PATH": filepath.Join(dir, "meta.db"), "MOTTE_BUCKET_KIND": "fs", "MOTTE_BUCKET": dir,
		"MOTTE_TRUSTED_KEYS": `[{"kid":"k","key":"` + key.Public().String() + `","scopes":["read"]}]`, "MOTTE_LISTEN": "127.0.0.1:0", "MOTTE_METRICS": taken.Addr().String()}
	err = run(slog.New(slog.DiscardHandler), func(name string) string { return env[name] }, func() {})
	if !errors.Is(err, syscall.EADDRINUSE) {
		t.Errorf("with a metrics address that is in use: %v", err)
	}
}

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

func TestRepoCreateWithAHomeNeedsTheRollbackRuleAccepted(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t, testserver.InMemory(), testserver.WithHomes("east"))
	env := map[string]string{"MOTTE_URL": ts.URL, "MOTTE_TOKEN": ts.OperatorGrant(t)}
	path := "repo_" + strings.Repeat("a", 26)
	for _, c := range []struct {
		args []string
		code int
		out  string
	}{
		{[]string{"--home", "east", "--no-rollback", "w"}, 2, "usage"},
		{[]string{"--path", path, "--no-rollback", "w"}, 2, "usage"},
		{[]string{"--path", path, "--home", "east", "w"}, 2, "no replica may run an older release"},
		{[]string{"--path", path, "--home", "west", "--no-rollback", "w"}, 1, "invalid_body"},
		{[]string{"--path", path, "--home", "east", "--no-rollback", "w"}, 0, "guards: forward [\"main\"], fixed [\"refs/tags/*\"]\n" + path + "\n"},
		{[]string{"--path", path, "--fixed", "v*", "w"}, 2, "usage"},
		{[]string{"--path", path, "w"}, 1, "vcs_generation_conflict"},
	} {
		var out bytes.Buffer
		if code := runRepo(t.Context(), append([]string{"create"}, c.args...), func(k string) string { return env[k] }, &out, &out); code != c.code || !strings.Contains(out.String(), c.out) {
			t.Errorf("create %v: exit %d, %q, want %d and %q", c.args, code, out.String(), c.code, c.out)
		}
	}
	for _, c := range []struct {
		args string
		code int
		out  string
	}{
		{"guards --fixed v* " + path, 0, "guards: forward [], fixed [\"v*\"]\n"},
		{"guards --forward  " + path, 0, "guards: forward [], fixed []\n"},
		{"guards", 2, "usage"},
		{"accept --from " + strings.Repeat("1", 40) + " --to " + strings.Repeat("2", 40) + " -- " + path + " main", 1, "vcs_generation_conflict"},
		{"accept -- " + path + " main", 2, "usage"},
	} {
		var out bytes.Buffer
		if code := runRepo(t.Context(), strings.Split(c.args, " "), func(k string) string { return env[k] }, &out, &out); code != c.code || !strings.Contains(out.String(), c.out) {
			t.Errorf("%s: exit %d, %q, want %d and %q", c.args, code, out.String(), c.code, c.out)
		}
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

func TestKeyAndAuditCommandsRegisterRevokeAndListTheTrail(t *testing.T) {
	t.Parallel()
	ts := testserver.Start(t)
	env := map[string]string{"MOTTE_URL": ts.URL, "MOTTE_TOKEN": ts.OperatorGrant(t)}
	run := func(stdin string, args ...string) (int, string) {
		var out, errOut bytes.Buffer
		code := runKey(t.Context(), args, func(k string) string { return env[k] }, strings.NewReader(stdin), &out, &errOut)
		return code, out.String() + errOut.String()
	}
	priv, err := signing.Generate()
	if err != nil {
		t.Fatal(err)
	}
	kid := signing.KeyID("dk_", priv.Public())
	add := []string{"add", "--principal", "dev@example.test", "--public-key", "-", "--class", "file", "--scope", "read", "--scope", "write", "--repo", "native:repo_x"}
	if code, out := run(priv.Public().String()+"\n", add...); code != 0 || out != kid+"\n" {
		t.Errorf("add: exit %d, %q, want 0 and the kid", code, out)
	}
	if code, _ := run("not a key", add...); code != 1 {
		t.Errorf("add of a bad key: exit %d, want 1", code)
	}
	if code, out := run("", "list"); code != 0 || !strings.Contains(out, kid) || !strings.Contains(out, "active") {
		t.Errorf("list: exit %d, %q, want the active key", code, out)
	}
	if code, out := run("", "revoke", kid); code != 0 {
		t.Errorf("revoke: exit %d, %q, want 0", code, out)
	}
	if code, out := run("", "list"); code != 0 || !strings.Contains(out, "revoked 20") {
		t.Errorf("list after revoke: exit %d, %q, want the revoked time", code, out)
	}
	if code, _ := run("", "add", "--principal", "x"); code != 2 {
		t.Errorf("add with no key: exit %d, want 2", code)
	}
	var out, errOut bytes.Buffer
	if code := runAudit(t.Context(), []string{"--since", "1h"}, func(k string) string { return env[k] }, &out, &errOut); code != 0 || strings.Count(out.String(), "key-") != 2 {
		t.Errorf("audit: exit %d, %q %q, want the add and the revoke", code, out.String(), errOut.String())
	}
}

func TestCommandsSendTheHeadersOfTheHeadersFile(t *testing.T) {
	t.Parallel()
	var got atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.Store(r.Header.Get("CF-Access-Client-Id"))
		_, _ = w.Write([]byte(`{"keys":[]}`))
	}))
	t.Cleanup(srv.Close)
	file := filepath.Join(t.TempDir(), "headers")
	if err := os.WriteFile(file, []byte("CF-Access-Client-Id: abc\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"MOTTE_URL": srv.URL, "MOTTE_TOKEN": "t", "MOTTE_HEADERS_FILE": file}
	var out, errOut bytes.Buffer
	if code := runKey(t.Context(), []string{"list"}, func(k string) string { return env[k] }, nil, &out, &errOut); code != 0 || got.Load() != "abc" {
		t.Errorf("list: exit %d, header %v (%s), want 0 and the header of the file", code, got.Load(), errOut.String())
	}
	env["MOTTE_HEADERS_FILE"] = file + ".missing"
	if code := runKey(t.Context(), []string{"list"}, func(k string) string { return env[k] }, nil, &out, &errOut); code != 1 {
		t.Errorf("list with an unreadable headers file: exit %d, want 1", code)
	}
}

func TestTheServerEndsIdleConnectionsAndSlowHeaders(t *testing.T) {
	t.Parallel()
	if hs := httpServer("", nil); hs.IdleTimeout != 620*time.Second || hs.ReadHeaderTimeout != 10*time.Second {
		t.Errorf("idle %v and headers %v, want 620 s and 10 s", hs.IdleTimeout, hs.ReadHeaderTimeout)
	}
}
