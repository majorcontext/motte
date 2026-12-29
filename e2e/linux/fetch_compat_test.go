//go:build linux

package linux_test

import (
	"bytes"
	"compress/zlib"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
	"go.majorcontext.com/motte/testserver"
)

// TestJJFetchesFromAGitOriginOverThePluginOfThePreviousRelease fetches main of a git origin twice: once when the store
// holds the new commits, and once when it holds only the older one. Origin lacks a blob of each commit that the store
// holds, so a fetch that asks git for it fails. The fetch goes to git on every doubt and says so only in its span, so over
// a whole origin this test would pass although the plugin serves nothing of the path from the store. A jj that needs more
// than the previous plugin serves must change this test, which makes the loss of that path for one release a decision.
func TestJJFetchesFromAGitOriginOverThePluginOfThePreviousRelease(t *testing.T) {
	t.Parallel()
	if os.Geteuid() != 0 {
		transporttest.SkipOrFail(t, requireEnv, "the test mounts FUSE and overlayfs and needs root")
	}
	jj := binary(t, "MOTTE_TEST_JJ", "")
	vfsd := binary(t, "MOTTE_TEST_VFSD", "go.majorcontext.com/motte/cmd/motte-vfsd")

	const repo, url = "gh:acme/widgets", "https://origin.test/r.git"
	srv := testserver.Start(t)
	op := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)), client.WithBudget(0))
	_, err := op.Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo})
	mustf(t, err, "claim")
	nodeGrant := srv.NodeGrant(t, "w1", 1, repo)
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant(nodeGrant)}

	origin := filepath.Join(t.TempDir(), "origin.git")
	out, err := testcount.Command(t, "git", "init", "--quiet", "--bare", "--initial-branch=main", origin).CombinedOutput()
	mustf(t, err, "git init: %s", out)
	names := map[gitpack.Type]string{gitpack.Blob: "blob", gitpack.Tree: "tree", gitpack.Commit: "commit"}
	loose := func(o gitpack.Object) {
		var b bytes.Buffer
		z := zlib.NewWriter(&b)
		_, _ = fmt.Fprintf(z, "%s %d\x00%s", names[o.Type], len(o.Data), o.Data)
		mustf(t, z.Close(), "compress an object")
		sha := gitpack.Hash(o.Type, o.Data).String()
		mustf(t, os.MkdirAll(filepath.Join(origin, "objects", sha[:2]), 0o755), "object directory")
		mustf(t, os.WriteFile(filepath.Join(origin, "objects", sha[:2], sha[2:]), b.Bytes(), 0o644), "write an object")
	}
	commit := func(parent, body string) (string, []gitpack.Object) {
		var objs []gitpack.Object
		blob := put(t, &objs, gitpack.Blob, []byte(body))
		tree := put(t, &objs, gitpack.Tree, store.EncodeTree([]store.Entry{{Name: "a", Mode: 0o100644, SHA: blob}}))
		text := fmt.Sprintf("tree %s\n", tree)
		if parent != "" {
			text += "parent " + parent + "\n"
		}
		text += "author a <a@x> 1700000000 +0000\ncommitter a <a@x> 1700000000 +0000\n\n" + body + "\n"
		return put(t, &objs, gitpack.Commit, []byte(text)).String(), objs
	}
	base, objs := commit("", "base")
	mustf(t, st.PutObjects(t.Context(), objs), "put the base")
	for _, o := range objs {
		loose(o)
	}
	wk := startWorkspace(t, vfsd, jj, srv.URL, repo, base, nodeGrant, "--origin-url", url, "--origin-branch", "main")

	tip := base
	for _, c := range []struct {
		body           string
		inStore, inGit bool
	}{{"first", true, false}, {"second", true, false}, {"older", true, false}, {"newest", false, true}} {
		tip, objs = commit(tip, c.body)
		if c.inStore {
			mustf(t, st.PutObjects(t.Context(), objs), "put %s", c.body)
		}
		for _, o := range objs {
			if c.inGit || o.Type != gitpack.Blob {
				loose(o)
			}
		}
		if c.body != "second" && c.body != "newest" {
			continue
		}
		mustf(t, os.WriteFile(filepath.Join(origin, "refs", "heads", "main"), []byte(tip+"\n"), 0o644), "move main of origin")
		fetch := wk.command("motte", "fetch", "-b", "main")
		fetch.Env = append(fetch.Env, "GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=url.file://"+origin+".insteadOf", "GIT_CONFIG_VALUE_0="+url)
		out, err := fetch.CombinedOutput()
		mustf(t, err, "fetch %s: %s", c.body, out)
		if got := wk.jj("log", "--ignore-working-copy", "-r", "main@origin", "--no-graph", "-T", "commit_id"); got != tip {
			t.Errorf("main@origin is %s after the fetch of %s, want %s", got, c.body, tip)
		}
		sha, err := gitpack.ParseSHA(tip)
		mustf(t, err, "tip")
		if _, _, err := st.Object(t.Context(), sha); err != nil {
			t.Errorf("the store lacks %s: %v", c.body, err)
		}
	}
	wk.stop(t)
}
