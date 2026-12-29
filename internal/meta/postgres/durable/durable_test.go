package durable_test

import (
	"bufio"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/internal/meta/postgres"
	"go.majorcontext.com/motte/internal/meta/smallstore"
	"go.majorcontext.com/motte/internal/pgtest"
	"go.majorcontext.com/motte/meta"
)

func TestMain(m *testing.M) { os.Exit(testcount.Run(m)) }

type cluster struct {
	t        *testing.T
	postgres string
	data     string
	dir      string
	cmd      *exec.Cmd
}

func binary(t *testing.T, name string) string {
	t.Helper()
	if dir := os.Getenv(pgtest.BinEnv); dir != "" {
		return filepath.Join(dir, name)
	}
	p, err := exec.LookPath(name)
	if err != nil {
		if os.Getenv(pgtest.RequireEnv) == "1" {
			t.Fatalf("no %s binary", name)
		}
		t.Skipf("no %s binary", name)
	}
	return p
}

func newCluster(t *testing.T) *cluster {
	t.Helper()
	initdb, postgres := binary(t, "initdb"), binary(t, "postgres")
	dir, err := os.MkdirTemp("", "pgd")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	c := &cluster{t: t, postgres: postgres, data: filepath.Join(dir, "data"), dir: dir}
	cmd := testcount.Command(t, initdb, "-D", c.data, "-E", "UTF8", "-U", "postgres", "-A", "trust")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("initdb: %v\n%s", err, out)
	}
	return c
}

func (c *cluster) start() string {
	c.t.Helper()
	cmd := testcount.Command(c.t, c.postgres, "-D", c.data, "-k", c.dir, "-c", "listen_addresses=", "-c", "max_connections=50")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	pipe, err := cmd.StderrPipe()
	if err != nil {
		c.t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		c.t.Fatal(err)
	}
	c.cmd = cmd
	c.t.Cleanup(c.kill)
	ready := make(chan error, 1)
	go func() {
		sc := bufio.NewScanner(pipe)
		var seen []string
		for sc.Scan() {
			seen = append(seen, sc.Text())
			if strings.Contains(sc.Text(), "ready to accept connections") {
				ready <- nil
				for sc.Scan() {
				}
				return
			}
		}
		ready <- fmt.Errorf("postgres exited before it was ready:\n%s", strings.Join(seen, "\n"))
	}()
	if err := <-ready; err != nil {
		c.t.Fatal(err)
	}
	u := url.URL{Scheme: "postgres", User: url.User("postgres"), Path: "/postgres", RawQuery: url.Values{"host": {c.dir}}.Encode()}
	return u.String()
}

func (c *cluster) kill() {
	if c.cmd == nil {
		return
	}
	_ = syscall.Kill(-c.cmd.Process.Pid, syscall.SIGKILL)
	_ = c.cmd.Wait()
	c.cmd = nil
}

func TestAReceiptSurvivesAKillOfTheDatabaseWithFsyncOn(t *testing.T) {
	t.Parallel()
	c := newCluster(t)
	ctx := t.Context()
	s, err := postgres.Open(ctx, c.start(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"fsync", "synchronous_commit", "full_page_writes"} {
		var v string
		if err := s.Pool.QueryRow(ctx, "SHOW "+name).Scan(&v); err != nil || v != "on" {
			t.Fatalf("%s = %q, %v; the test needs it on", name, v, err)
		}
	}
	rt := "native:durable"
	if err := s.CreateRepo(ctx, meta.Repo{Path: "durable", Name: "n", Owner: "o"}, rt, "1111111111111111111111111111111111111111"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Claim(ctx, "ws1", 1, "o1", rt); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	commit := smallstore.Commit{
		Workspace: "ws1", Epoch: 1, Repo: rt, ID: "c1", Digest: "d1", Heads: []string{"h1"}, Body: []byte("blob-bytes"),
		Items:  []smallstore.Item{{Key: smallstore.Key{Kind: "git", ID: "g1"}, Offset: 0, Length: 10}},
		Limits: smallstore.Limits{WorkspaceBodies: 9, WorkspaceBytes: 99, RepoBodies: 9, RepoBytes: 99}, Now: now, Expires: now.Add(time.Hour),
	}
	receipt, err := s.CommitSmall(ctx, commit)
	if err != nil {
		t.Fatal(err)
	}
	s.Pool.Close()
	c.kill()

	s2, err := postgres.Open(ctx, c.start(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Pool.Close()
	got, err := s2.SmallOutcome(ctx, "ws1", "c1")
	if err != nil || got.Generation != receipt.Generation || got.Digest != receipt.Digest {
		t.Fatalf("outcome = %+v, %v; the receipt was %+v", got, err, receipt)
	}
	if h, err := s2.OpHeads(ctx, "ws1"); err != nil || h.Generation != receipt.Generation || len(h.Heads) != 1 || h.Heads[0] != "h1" {
		t.Fatalf("op heads = %+v, %v after the kill", h, err)
	}
	v, err := s2.SmallRead(ctx, rt, "ws1", []smallstore.Key{{Kind: "git", ID: "g1"}})
	if err != nil || len(v.Hits) != 1 || string(v.Hits[0].Data) != "blob-bytes" || v.Pending != 1 {
		t.Fatalf("read = %+v, %v after the kill", v, err)
	}
	again, err := s2.CommitSmall(ctx, commit)
	if err != nil || !again.Repeat || again.Generation != receipt.Generation {
		t.Fatalf("repeat after the kill = %+v, %v", again, err)
	}
}
