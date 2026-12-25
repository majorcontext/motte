//go:build linux

package linux_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
	"go.majorcontext.com/motte/testserver"
)

const requireEnv = "MOTTE_TEST_REQUIRE_COMPAT"

func TestMain(m *testing.M) {
	if os.Getenv(workloadEnv) != "" {
		workloadMain()
		return
	}
	code := testcount.Run(m)
	for _, d := range []string{builtDir, registrarDir, hookDir} {
		if d != "" {
			_ = os.RemoveAll(d)
		}
	}
	os.Exit(code)
}

func binary(t *testing.T, env, build string) string {
	t.Helper()
	if path := os.Getenv(env); path != "" {
		abs, err := filepath.Abs(path)
		mustf(t, err, "%s", env)
		if _, err := os.Stat(abs); err != nil {
			transporttest.SkipOrFail(t, requireEnv, env+" names no file: "+err.Error())
		}
		return abs
	}
	if build == "" {
		transporttest.SkipOrFail(t, requireEnv, env+" is unset")
	}
	out := filepath.Join(t.TempDir(), filepath.Base(build))
	if b, err := testcount.Command(t, "go", "build", "-o", out, build).CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", build, err, b)
	}
	return out
}

func mustf(t *testing.T, err error, format string, a ...any) {
	t.Helper()
	if err != nil {
		t.Fatalf(format+": %v", append(a, err)...)
	}
}

func put(t *testing.T, objs *[]gitpack.Object, typ gitpack.Type, data []byte) gitpack.SHA {
	t.Helper()
	*objs = append(*objs, gitpack.Object{Type: typ, Data: data})
	return gitpack.Hash(typ, data)
}

// TestTheJJOfTheBoxRunsOverThePluginOfThePreviousRelease runs the jj of MOTTE_TEST_JJ in a kernel overlay over a mount
// of the motte-vfsd of MOTTE_TEST_VFSD, as a box does on a node that still runs the plugin of the previous release.
func TestTheJJOfTheBoxRunsOverThePluginOfThePreviousRelease(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		transporttest.SkipOrFail(t, requireEnv, "the test mounts FUSE and overlayfs and needs root")
	}
	jj := binary(t, "MOTTE_TEST_JJ", "")
	vfsd := binary(t, "MOTTE_TEST_VFSD", "go.majorcontext.com/motte/cmd/motte-vfsd")

	const repo = "gh:acme/widgets"
	srv := testserver.Start(t)
	op := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)), client.WithBudget(0))
	_, err := op.Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo})
	mustf(t, err, "claim")
	nodeGrant := srv.NodeGrant(t, "w1", 1, repo)
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant(nodeGrant)}

	var objs []gitpack.Object
	var dirs []store.Entry
	want := map[string]bool{}
	for i := range 30 {
		blob := put(t, &objs, gitpack.Blob, []byte(fmt.Sprint(i)))
		sub := put(t, &objs, gitpack.Tree, store.EncodeTree([]store.Entry{{Name: "f", Mode: 0o100644, SHA: blob}}))
		dirs = append(dirs, store.Entry{Name: fmt.Sprintf("d%02d", i), Mode: 0o40000, SHA: sub})
		want[fmt.Sprintf("d%02d/f", i)] = true
	}
	sort.Slice(dirs, func(i, j int) bool { return dirs[i].Name < dirs[j].Name })
	root := put(t, &objs, gitpack.Tree, store.EncodeTree(dirs))
	base := put(t, &objs, gitpack.Commit, []byte(fmt.Sprintf("tree %s\nauthor a <a@x> 1700000000 +0000\ncommitter a <a@x> 1700000000 +0000\n\nm\n", root)))
	mustf(t, st.PutObjects(t.Context(), objs), "put the base")

	wk := startWorkspace(t, vfsd, jj, srv.URL, repo, base.String(), nodeGrant)
	ws, runJJ := wk.ws, wk.jj

	got := map[string]bool{}
	for _, l := range strings.Fields(runJJ("file", "list", "-r", "@", "--ignore-working-copy")) {
		got[l] = true
	}
	if len(got) != len(want) {
		t.Fatalf("jj file list names %d files, want %d: %v", len(got), len(want), got)
	}
	for p := range want {
		if !got[p] {
			t.Errorf("jj file list lacks %s", p)
		}
	}

	added := []byte("new\n")
	mustf(t, os.WriteFile(filepath.Join(ws, "added"), added, 0o644), "write in the workspace")
	var snap struct{ Commit string }
	mustf(t, json.Unmarshal([]byte(runJJ("motte", "snapshot")), &snap), "snapshot answer")
	sha, err := gitpack.ParseSHA(snap.Commit)
	mustf(t, err, "snapshot commit %q", snap.Commit)
	_, commit, err := st.Object(t.Context(), sha)
	mustf(t, err, "read the snapshot commit")
	tree, err := gitpack.ParseSHA(strings.TrimPrefix(strings.SplitN(string(commit), "\n", 2)[0], "tree "))
	mustf(t, err, "the tree of the snapshot commit")
	_, treeData, err := st.Object(t.Context(), tree)
	mustf(t, err, "read the snapshot tree")
	entries := map[string]string{}
	for len(treeData) > 0 {
		sp, nul := bytes.IndexByte(treeData, ' '), bytes.IndexByte(treeData, 0)
		if sp < 0 || nul < sp || len(treeData) < nul+21 {
			t.Fatalf("a tree entry is cut: %q", treeData)
		}
		entries[string(treeData[sp+1:nul])] = fmt.Sprintf("%x", treeData[nul+1:nul+21])
		treeData = treeData[nul+21:]
	}
	if entries["added"] != gitpack.Hash(gitpack.Blob, added).String() || len(entries) != len(dirs)+1 {
		t.Errorf("the snapshot tree is %v, want the %d directories and added", entries, len(dirs))
	}
	if out := runJJ("status"); !strings.Contains(out, "added") {
		t.Errorf("jj status does not name the new file:\n%s", out)
	}

	wk.stop(t)
}
