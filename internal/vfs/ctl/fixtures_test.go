//go:build linux

package ctl_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"testing/fstest"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerpack"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/layers"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/tel"
	"go.majorcontext.com/motte/internal/vfs/upperdir"
	"go.majorcontext.com/motte/testserver"
)

type step struct {
	Name    string          `json:"name"`
	Given   string          `json:"given"`
	Request json.RawMessage `json:"request"`
	Raw     string          `json:"raw"`
	Answer  json.RawMessage `json:"answer"`
}

// daemon is a real control socket over the real service and a lower layer on an in-memory upper directory.
type daemon struct {
	epoch *ctl.Epoch
	t     *testing.T
	st    *store.HTTPStore
	up    *upperdir.MemFS
	vfs   *lower.VFS
	conn  net.Conn
	rd    *bufio.Reader
	stop  context.CancelFunc
	srv   *testserver.Server
	lay   *layers.Service
}

func startDaemon(t *testing.T, maxLine int) *daemon { return startDaemonLogged(t, maxLine, nil) }

func startDaemonLogged(t *testing.T, maxLine int, log *slog.Logger, opts ...testserver.Option) *daemon {
	t.Helper()
	const repo = "gh:acme/widgets"
	srv := testserver.Start(t, append([]testserver.Option{testserver.WithPostgres("")}, opts...)...)
	op := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)), client.WithBudget(0))
	if _, err := op.Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo}); err != nil {
		t.Fatal(err)
	}
	epoch := ctl.NewEpoch(1)
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: func(context.Context) (string, error) { return srv.NodeGrant(t, "w1", epoch.Load(), repo), nil }}
	blob := func(s string) gitpack.Object { return gitpack.Object{Type: gitpack.Blob, Data: []byte(s)} }
	entry := func(mode uint32, name string, o gitpack.Object) store.Entry {
		return store.Entry{Name: name, Mode: mode, SHA: gitpack.Hash(o.Type, o.Data)}
	}
	d := gitpack.Object{Type: gitpack.Tree, Data: store.EncodeTree([]store.Entry{entry(0o100644, "x", blob("2"))})}
	root := gitpack.Object{Type: gitpack.Tree, Data: store.EncodeTree([]store.Entry{entry(0o100644, "a", blob("1")), entry(0o40000, "d", d)})}
	commit := gitpack.Object{Type: gitpack.Commit, Data: []byte(fmt.Sprintf("tree %s\nauthor a <a@x> 1700000000 +0000\ncommitter a <a@x> 1700000000 +0000\n\nm\n", gitpack.Hash(root.Type, root.Data)))}
	if err := st.PutObjects(t.Context(), []gitpack.Object{blob("1"), blob("2"), d, root, commit}); err != nil {
		t.Fatal(err)
	}
	up := upperdir.NewMemFS()
	lay := layers.New(t.Context(), fstest.MapFS{
		"pnpm-lock.yaml":      {Data: []byte("lock")},
		"node_modules/a/x.js": {Data: []byte("a")},
	}, st, layerpack.Limits{}, []layers.Declaration{{Platform: "linux/amd64/glibc", Mount: "/work/app", Roots: []string{"node_modules"}, Files: []string{"pnpm-lock.yaml"}}})
	lay.SetMounts(map[string]layers.Mount{"e351e3da624489c7b14a883bfd25fe209c9624ddcf8d1ec665b36a51a047d594": {Base: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}, []layers.MountInfo{{Index: 0, Key: "e351e3da624489c7b14a883bfd25fe209c9624ddcf8d1ec665b36a51a047d594", Mount: layers.Mount{Base: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}, Roots: []string{"node_modules"}}})
	t.Cleanup(lay.Close)
	v, err := lower.New(t.Context(), lower.Config{Telemetry: tel.Telemetry{Logger: log}, Store: st, CacheDir: t.TempDir(), Base: gitpack.Hash(commit.Type, commit.Data), UpperFS: up})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	dir, err := os.MkdirTemp("", "ctl")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "s")
	l, err := ctl.Listen(sock, os.Getuid(), os.Getgid())
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		_ = (&ctl.Server{Store: st, Cache: v.Cache(), Workspace: v, MaxLine: maxLine, Epoch: epoch, Layers: lay, ID: "w1"}).Serve(ctx, l)
		close(done)
	}()
	t.Cleanup(func() { stop(); <-done })
	c, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return &daemon{t: t, st: st, up: up, vfs: v, conn: c, rd: bufio.NewReader(c), stop: stop, srv: srv, lay: lay, epoch: epoch}
}

func (d *daemon) send(line string) map[string]any {
	d.t.Helper()
	if _, err := fmt.Fprintln(d.conn, line); err != nil {
		d.t.Fatal(err)
	}
	return d.read()
}

func (d *daemon) read() map[string]any {
	d.t.Helper()
	line, err := d.rd.ReadBytes('\n')
	if err != nil {
		d.t.Fatalf("read answer: %v", err)
	}
	var ans map[string]any
	if err := json.Unmarshal(line, &ans); err != nil {
		d.t.Fatalf("answer %q: %v", line, err)
	}
	return ans
}

func memFile(body string) upperdir.MemNode {
	return upperdir.MemNode{Mode: 0o644, Size: int64(len(body)), Data: []byte(body)}
}

// match reports whether got equals want. The string "*" in want matches any value that is present.
func match(got, want any) bool {
	if s, ok := want.(string); ok && s == "*" {
		return got != nil
	}
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok || len(g) != len(w) {
			return false
		}
		for k, wv := range w {
			if gv, present := g[k]; !present || !match(gv, wv) {
				return false
			}
		}
		return true
	case []any:
		g, ok := got.([]any)
		if !ok || len(g) != len(w) {
			return false
		}
		for i := range w {
			if !match(g[i], w[i]) {
				return false
			}
		}
		return true
	}
	return reflect.DeepEqual(got, want)
}

func TestControlProtocolFixtures(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("../../../testdata/ctl/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no fixtures: %v", err)
	}
	for _, f := range files {
		t.Run(strings.TrimSuffix(filepath.Base(f), ".json"), func(t *testing.T) {
			raw, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			var fx struct{ Steps []step }
			if err := json.Unmarshal(raw, &fx); err != nil {
				t.Fatal(err)
			}
			var opts []testserver.Option
			if strings.TrimSuffix(filepath.Base(f), ".json") == "commitsmall" {
				opts = append(opts, testserver.WithSmallCommit())
			}
			d := startDaemonLogged(t, 0, nil, opts...)
			for _, s := range fx.Steps {
				if s.Given == "edited" {
					d.up.Put("a", memFile("one"))
					d.up.Put("n", memFile("new"))
				}
				line := s.Raw
				if line == "" {
					line = string(s.Request)
				}
				var want any
				if err := json.Unmarshal(s.Answer, &want); err != nil {
					t.Fatal(err)
				}
				got := d.send(line)
				delete(got, "upper_entries")
				if !match(got, want) {
					t.Errorf("%s: request %s\n got  %v\n want %s", s.Name, line, got, s.Answer)
				}
				if code, _ := got["code"].(string); code != "" && code != "unknown_op" && !strings.Contains(got["err"].(string), code) {
					t.Errorf("%s: err %q lacks its code %q, which a released shim matches in the text", s.Name, got["err"], code)
				}
			}
		})
	}
}

func TestRebindFollowsAClaimOfTheStore(t *testing.T) {
	t.Parallel()
	d := startDaemon(t, 0)
	op := client.New(d.srv.URL, client.StaticGrant(d.srv.OperatorGrant(t)), client.WithBudget(0))
	if _, err := op.Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 2, Owner: "o", Repo: "gh:acme/widgets"}); err != nil {
		t.Fatal(err)
	}
	if got := d.send(`{"op":"opheads"}`); got["code"] != "vcs_claim_lost" {
		t.Fatalf("a mount at epoch 1 after a claim at 2 answers %v", got)
	}
	d.epoch.Freeze()
	if got := d.send(`{"op":"rebind","epoch":2}`); got["code"] != "busy" || d.epoch.Load() != 1 {
		t.Fatalf("a rebind while the epoch is frozen answers %v, epoch %d", got, d.epoch.Load())
	}
	d.epoch.Unfreeze()
	if got := d.send(`{"op":"rebind","epoch":2}`); got["epoch"] != float64(2) {
		t.Fatalf("rebind 2 answers %v", got)
	}
	if got := d.send(`{"op":"opheads"}`); got["err"] != nil {
		t.Fatalf("a mount after rebind 2 answers %v", got)
	}
	if got := d.send(`{"op":"rebind","epoch":1}`); got["code"] != "vcs_claim_lost" {
		t.Fatalf("a lower rebind answers %v", got)
	}
	first, second := d.send(`{"op":"whoami"}`), d.send(`{"op":"whoami"}`)
	if id, _ := first["instance"].(string); !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(id) || second["instance"] != id || first["epoch"] != float64(2) {
		t.Fatalf("whoami answers %v then %v", first, second)
	}
}
