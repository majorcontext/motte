//go:build darwin

package macos_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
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

// TestBarrierSnapshotRecordsEveryWrite runs the real jj motte snapshot over a real mount-nfs process, with the
// writes of TestBarrier still unsynced, and requires the blob of each path in the new tree to equal its payload.
func TestBarrierSnapshotRecordsEveryWrite(t *testing.T) {
	t.Parallel()
	jj := jjBinary(t)
	d := newDaemon(t)
	st, base, tmp, mnt, sock := d.st, d.base, d.tmp, d.mnt, d.sock
	cmd, exited := d.start(t)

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
	mustf(t, cmd.Process.Signal(syscall.SIGTERM), "stop mount-nfs")
	mustf(t, <-exited, "mount-nfs after SIGTERM")
}

func mustSHA(t *testing.T, s string) gitpack.SHA {
	t.Helper()
	sha, err := gitpack.ParseSHA(s)
	mustf(t, err, "parse %q", s)
	return sha
}
