//go:build darwin

package macos_test

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/majorcontext/tools/testcount"

	"github.com/majorcontext/motte/api"
	"github.com/majorcontext/motte/client"
	"github.com/majorcontext/motte/internal/gitpack"
	"github.com/majorcontext/motte/internal/vfs/store"
	"github.com/majorcontext/motte/internal/vfs/transport/transporttest"
	"github.com/majorcontext/motte/testserver"
	"github.com/majorcontext/motte/volume"
)

// jjBinary is the jj of the crate: MOTTE_TEST_JJ, or jj/target/release/jj. MOTTE_TEST_REQUIRE_JJ=1 makes a missing
// binary fail the test.
func jjBinary(t *testing.T) string {
	t.Helper()
	path := os.Getenv("MOTTE_TEST_JJ")
	if path == "" {
		path = "../../jj/target/release/jj"
	}
	abs, err := filepath.Abs(path)
	if err == nil {
		_, err = os.Stat(abs)
	}
	if err != nil {
		transporttest.SkipOrFail(t, "MOTTE_TEST_REQUIRE_JJ", "the jj binary is not built: "+path)
	}
	return abs
}

// treeBlobs reads the entries of a flat tree object: mode, name, NUL and a 20-byte SHA.
func treeBlobs(t *testing.T, data []byte) map[string]string {
	t.Helper()
	out := map[string]string{}
	for len(data) > 0 {
		sp, nul := bytes.IndexByte(data, ' '), bytes.IndexByte(data, 0)
		if sp < 0 || nul < sp || len(data) < nul+21 {
			t.Fatalf("a tree entry is cut: %q", data)
		}
		out[string(data[sp+1:nul])] = fmt.Sprintf("%x", data[nul+1:nul+21])
		data = data[nul+21:]
	}
	return out
}

// TestBarrierSnapshotRecordsEveryWrite runs the real jj motte snapshot over a real mount-fskit process, with the
// writes of TestBarrier still unsynced, and requires the blob of each path in the new tree to equal its payload.
func TestBarrierSnapshotRecordsEveryWrite(t *testing.T) {
	const env = "MOTTE_TEST_REQUIRE_FSKIT"
	if out, _ := testcount.Command(t, "pluginkit", "-mAv", "-p", "com.apple.fskit.fsmodule").Output(); !strings.Contains(string(out), "MotteFS") {
		transporttest.SkipOrFail(t, env, "pluginkit does not list the MotteFS extension")
	}
	group := os.Getenv("MOTTE_TEST_FSKIT_GROUP")
	if group == "" {
		transporttest.SkipOrFail(t, env, "MOTTE_TEST_FSKIT_GROUP names no group container directory")
	}
	jj := jjBinary(t)

	const repo = "gh:acme/widgets"
	srv := testserver.Start(t)
	op := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)))
	_, err := op.Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo})
	mustf(t, err, "claim")
	nodeGrant := srv.NodeGrant(t, "w1", 1, repo)
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant(nodeGrant)}
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte("K")}
	root := gitpack.Object{Type: gitpack.Tree, Data: store.EncodeTree([]store.Entry{{Name: "keep", Mode: 0o100644, SHA: gitpack.Hash(blob.Type, blob.Data)}})}
	commit := gitpack.Object{Type: gitpack.Commit, Data: []byte(fmt.Sprintf("tree %s\nauthor a <a@x> 1700000000 +0000\ncommitter a <a@x> 1700000000 +0000\n\nm\n", gitpack.Hash(root.Type, root.Data)))}
	mustf(t, st.PutObjects(t.Context(), []gitpack.Object{blob, root, commit}), "put the base")
	base := gitpack.Hash(commit.Type, commit.Data).String()

	vfsd := filepath.Join(t.TempDir(), "motte-vfsd")
	build := testcount.Command(t, "go", "build", "-o", vfsd, "github.com/majorcontext/motte/cmd/motte-vfsd")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build motte-vfsd: %v\n%s", err, out)
	}
	tmp := t.TempDir()
	mnt := filepath.Join(tmp, "mnt")
	ctlDir, err := os.MkdirTemp("", "c")
	mustf(t, err, "ctl dir")
	t.Cleanup(func() { _ = os.RemoveAll(ctlDir) })
	sock := filepath.Join(ctlDir, "s")
	cmd := testcount.Command(t, vfsd, "mount-fskit", "-api", srv.URL, "-commit", base, "-workspace", "w1", "-repo", repo,
		"-epoch", "1", "-group", group, "-state", filepath.Join(tmp, fmt.Sprintf("snap%d-%d", os.Getpid(), mounts.Add(1))),
		"-cache", filepath.Join(tmp, "cache"), "-mnt", mnt, "-ctl-sock", sock)
	cmd.Env = append(os.Environ(), volume.GrantEnv+"="+nodeGrant)
	stderr, err := cmd.StderrPipe()
	mustf(t, err, "stderr")
	mustf(t, cmd.Start(), "start mount-fskit")
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() { _ = cmd.Process.Kill() })
	log := bufio.NewScanner(stderr)
	for ready := false; !ready; {
		if !log.Scan() {
			t.Fatalf("mount-fskit ended before it mounted: %v", <-exited)
		}
		ready = strings.Contains(log.Text(), `"msg":"mounted"`)
	}
	go func() {
		for log.Scan() {
		}
	}()

	cfg := filepath.Join(tmp, "jj.toml")
	mustf(t, os.WriteFile(cfg, []byte("[user]\nname = \"t\"\nemail = \"t@example.test\"\n"), 0o600), "jj config")
	runJJ := func(args ...string) []byte {
		c := testcount.Command(t, jj, args...)
		c.Dir, c.Env = mnt, append(os.Environ(), "JJ_CONFIG="+cfg)
		out, err := c.Output()
		if err != nil {
			t.Fatalf("jj %v: %v\n%s", args, err, out)
		}
		return out
	}
	runJJ("motte", "init", "--sock", sock, "--commit", base, "--jj-root", filepath.Join(tmp, "jjroot"))

	var h holders
	defer h.release()
	want := startWriters(t, &h, mnt)
	rewriter := mapProcess(t, &h, filepath.Join(mnt, "rewritten"), false)
	rewriter.rewrite(t)
	snapshot := func() map[string]string {
		var snap struct{ Commit string }
		mustf(t, json.Unmarshal(runJJ("motte", "snapshot"), &snap), "snapshot answer")
		typ, data, err := st.Object(t.Context(), mustSHA(t, snap.Commit))
		mustf(t, err, "read the snapshot commit")
		if typ != gitpack.Commit || !bytes.HasPrefix(data, []byte("tree ")) {
			t.Fatalf("the snapshot commit is %v %q", typ, data)
		}
		_, treeData, err := st.Object(t.Context(), mustSHA(t, string(data[5:45])))
		mustf(t, err, "read the snapshot tree")
		return treeBlobs(t, treeData)
	}
	blobData := func(sha string) []byte {
		_, b, err := st.Object(t.Context(), mustSHA(t, sha))
		mustf(t, err, "read blob %s", sha)
		return b
	}
	var blobs map[string]string
	begin, end := window(func() { blobs = snapshot() })
	for name, b := range want {
		if sha := gitpack.Hash(gitpack.Blob, b).String(); blobs[name] != sha {
			t.Errorf("%s: the snapshot tree holds blob %q, want %s", name, blobs[name], sha)
		}
	}
	rewritten := blobData(blobs["rewritten"])
	last := rewriter.stop(t)
	requireRewrite(t, "rewritten", rewritten, rewriter.owed(t, begin, end), last)
	if sha := gitpack.Hash(gitpack.Blob, words(last)).String(); snapshot()["rewritten"] != sha {
		t.Errorf("rewritten: the snapshot after the last copy %d holds another blob, want %s", last, sha)
	}
	h.release()
	mustf(t, cmd.Process.Signal(syscall.SIGTERM), "stop mount-fskit")
	mustf(t, <-exited, "mount-fskit after SIGTERM")
}

func mustSHA(t *testing.T, s string) gitpack.SHA {
	t.Helper()
	sha, err := gitpack.ParseSHA(s)
	mustf(t, err, "parse %q", s)
	return sha
}
