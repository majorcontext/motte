package merged_test

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/coder/quartz"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/layerpack"
	"go.majorcontext.com/motte/internal/vfs/ctl"
	"go.majorcontext.com/motte/internal/vfs/layers"
	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/merged"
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

// startDaemon serves the control protocol over a real service and a merged file system on the base of the
// fixtures: a:"1" and d/x:"2".
func startDaemon(t *testing.T, opts ...testserver.Option) (*fx, net.Conn, *bufio.Reader) {
	return startDaemonWith(t, tel.Telemetry{}, opts...)
}

func startDaemonWith(t *testing.T, telemetry tel.Telemetry, opts ...testserver.Option) (*fx, net.Conn, *bufio.Reader) {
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
	lay := layers.New(t.Context(), fstest.MapFS{
		"pnpm-lock.yaml":      {Data: []byte("lock")},
		"node_modules/a/x.js": {Data: []byte("a")},
	}, st, layerpack.Limits{}, []layers.Declaration{{Platform: "linux/amd64/glibc", Mount: "/work/app", Roots: []string{"node_modules"}, Files: []string{"pnpm-lock.yaml"}}})
	lay.SetMounts(map[string]layers.Mount{"e351e3da624489c7b14a883bfd25fe209c9624ddcf8d1ec665b36a51a047d594": {Base: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}, []layers.MountInfo{{Index: 0, Key: "e351e3da624489c7b14a883bfd25fe209c9624ddcf8d1ec665b36a51a047d594", Mount: layers.Mount{Base: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}, Roots: []string{"node_modules"}}})
	t.Cleanup(lay.Close)
	v, err := lower.New(t.Context(), lower.Config{Store: st, CacheDir: t.TempDir(), Base: gitpack.Hash(commit.Type, commit.Data), UpperFS: upperdir.NewMemFS(), Telemetry: telemetry})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(v.Close)
	x := &fx{t: t, disk: newDisk(), base: v}
	f, err := merged.Open(t.Context(), merged.Options{Base: v, Disk: x.disk, Dir: "/u", Boot: "b1", Clock: quartz.NewMock(t)})
	if err != nil {
		t.Fatal(err)
	}
	x.fs = f
	dir, err := os.MkdirTemp("", "ctl")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	l, err := ctl.Listen(filepath.Join(dir, "s"), os.Getuid(), os.Getgid())
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		_ = (&ctl.Server{Store: st, Cache: v.Cache(), Workspace: f, Epoch: epoch, Layers: lay, ID: "w1"}).Serve(ctx, l)
		close(done)
	}()
	t.Cleanup(func() { stop(); <-done })
	c, err := net.Dial("unix", filepath.Join(dir, "s"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return x, c, bufio.NewReader(c)
}

// edit builds the given state "edited" by operations: a holds "one" and n holds "new".
func (x *fx) edit() {
	x.t.Helper()
	a := x.walk("a")
	x.size(a.Handle, 0)
	x.write(a.Handle, 0, "one")
	if _, err := x.try("n"); err != nil {
		x.create("n", "new")
	}
}

func TestControlProtocolFixturesOnTheMergedFileSystem(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("../../../testdata/ctl/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no fixtures: %v", err)
	}
	for _, file := range files {
		t.Run(strings.TrimSuffix(filepath.Base(file), ".json"), func(t *testing.T) {
			t.Parallel()
			raw, err := os.ReadFile(file)
			ok(t, err)
			var fixture struct{ Steps []step }
			ok(t, json.Unmarshal(raw, &fixture))
			var opts []testserver.Option
			if strings.TrimSuffix(filepath.Base(file), ".json") == "commitsmall" {
				opts = append(opts, testserver.WithSmallCommit())
			}
			x, conn, rd := startDaemon(t, opts...)
			for _, s := range fixture.Steps {
				if s.Given == "edited" {
					x.edit()
				}
				line := s.Raw
				if line == "" {
					line = string(s.Request)
				}
				var want any
				ok(t, json.Unmarshal(s.Answer, &want))
				_, err := fmt.Fprintln(conn, line)
				ok(t, err)
				got, err := rd.ReadBytes('\n')
				ok(t, err)
				var ans map[string]any
				ok(t, json.Unmarshal(got, &ans))
				if !match(ans, want) {
					t.Errorf("%s: request %s\n got  %v\n want %s", s.Name, line, ans, s.Answer)
				}
			}
		})
	}
}
