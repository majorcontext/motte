package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"go.majorcontext.com/tools/testcount"
	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
	"go.majorcontext.com/motte/testserver"
	"go.majorcontext.com/motte/volume"
)

const asDaemon = "MOTTE_VFSD_TEST_AS_DAEMON"

func TestMain(m *testing.M) {
	if os.Getenv(asDaemon) != "" {
		os.Exit(run())
	}
	os.Exit(testcount.Run(m))
}

func mounted(dir string) bool {
	if parent, err := filepath.EvalSymlinks(filepath.Dir(dir)); err == nil {
		dir = filepath.Join(parent, filepath.Base(dir))
	}
	n, _ := unix.Getfsstat(nil, unix.MNT_NOWAIT)
	buf := make([]unix.Statfs_t, n+8)
	n, _ = unix.Getfsstat(buf, unix.MNT_NOWAIT)
	for _, st := range buf[:n] {
		if unix.ByteSliceToString(st.Mntonname[:]) == dir {
			return true
		}
	}
	return false
}

// A mount-fskit that exits at once, prints the Linux-only message, or leaves the file system mounted after the
// signal, fails this test: a user cannot then read the commit through the mount, record an edit in the dirty set,
// or unmount by stopping the command.
func TestMountFSKitServesTheCommitAndUnmountsOnSIGTERM(t *testing.T) {
	t.Parallel()
	const env = "MOTTE_TEST_REQUIRE_FSKIT"
	out, _ := exec.Command("pluginkit", "-mAv", "-p", "com.apple.fskit.fsmodule").Output()
	if !strings.Contains(string(out), "MotteFS") {
		transporttest.SkipOrFail(t, env, "pluginkit does not list the MotteFS extension")
	}
	group := os.Getenv("MOTTE_TEST_FSKIT_GROUP")
	if group == "" {
		transporttest.SkipOrFail(t, env, "MOTTE_TEST_FSKIT_GROUP names no group container directory")
	}

	const repo = "gh:acme/widgets"
	srv := testserver.Start(t)
	op := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)))
	if _, err := op.Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo}); err != nil {
		t.Fatal(err)
	}
	grant := srv.NodeGrant(t, "w1", 1, repo)
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant(grant)}
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte("one")}
	root := gitpack.Object{Type: gitpack.Tree, Data: store.EncodeTree([]store.Entry{{Name: "a", Mode: 0o100644, SHA: gitpack.Hash(blob.Type, blob.Data)}})}
	commit := gitpack.Object{Type: gitpack.Commit, Data: []byte(fmt.Sprintf("tree %s\nauthor a <a@x> 1700000000 +0000\ncommitter a <a@x> 1700000000 +0000\n\nm\n", gitpack.Hash(root.Type, root.Data)))}
	if err := st.PutObjects(t.Context(), []gitpack.Object{blob, root, commit}); err != nil {
		t.Fatal(err)
	}

	tmp := t.TempDir()
	mnt := filepath.Join(tmp, "mnt")
	ctlDir, err := os.MkdirTemp("", "c")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(ctlDir) })
	sock := filepath.Join(ctlDir, "s")
	cmd := testcount.Command(t, os.Args[0], "mount-fskit", "-api", srv.URL, "-commit", gitpack.Hash(commit.Type, commit.Data).String(),
		"-workspace", "w1", "-repo", repo, "-epoch", "1", "-group", group, "-state", filepath.Join(tmp, fmt.Sprintf("vfsd%d", os.Getpid())),
		"-cache", filepath.Join(tmp, "cache"), "-mnt", mnt, "-ctl-sock", sock)
	cmd.Env = append(os.Environ(), asDaemon+"=1", volume.GrantEnv+"="+grant)
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() { _ = cmd.Process.Kill() })

	log := bufio.NewScanner(stderr)
	var lines []string
	for ready := false; !ready; {
		if !log.Scan() {
			t.Fatalf("the command ended before it mounted: %v\n%s", <-exited, strings.Join(lines, "\n"))
		}
		lines = append(lines, log.Text())
		ready = strings.Contains(log.Text(), `"msg":"mounted"`)
	}
	go func() {
		for log.Scan() {
		}
	}()

	if got, err := os.ReadFile(filepath.Join(mnt, "a")); err != nil || string(got) != "one" {
		t.Fatalf("read a = %q, %v, want one", got, err)
	}
	if err := os.WriteFile(filepath.Join(mnt, "n"), []byte("new"), 0o644); err != nil {
		t.Fatal(err)
	}
	c, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Write([]byte(`{"op":"dirty"}` + "\n")); err != nil {
		t.Fatal(err)
	}
	var ans struct {
		Entries []struct{ Path string }
	}
	if err := json.NewDecoder(c).Decode(&ans); err != nil || len(ans.Entries) != 1 || ans.Entries[0].Path != "n" {
		t.Fatalf("dirty = %+v, %v, want the path n", ans.Entries, err)
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := <-exited; err != nil {
		t.Fatalf("the command ends with %v after SIGTERM", err)
	}
	if mounted(mnt) {
		t.Fatalf("%s is still mounted after the command ended", mnt)
	}
}

type flakyDetach struct {
	transport.Attachment
	calls int
}

func (f *flakyDetach) Detach(context.Context) error {
	if f.calls++; f.calls == 1 {
		return errors.New("unmount: resource busy")
	}
	return nil
}

// A detach that fails once keeps the attachment served, so the command that returns at that failure ends the server
// under a volume that is still mounted.
func TestDetachFailureKeepsTheCommandRunningUntilARetrySucceeds(t *testing.T) {
	t.Parallel()
	att := &flakyDetach{}
	retry := make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- detachUntilDone(t.Context(), att, retry) }()
	select {
	case err := <-done:
		t.Fatalf("the command ended with %v after one failed detach", err)
	case retry <- struct{}{}:
	}
	if err := <-done; err != nil || att.calls != 2 {
		t.Fatalf("detach = %v after %d calls, want nil after 2", err, att.calls)
	}
}

type failedAttach struct {
	releases int
}

func (f *failedAttach) Attach(context.Context, transport.Workspace) (transport.Attachment, error) {
	return nil, errors.New("mount: no extension")
}

func (f *failedAttach) Release(context.Context, transport.Workspace) (bool, error) {
	if f.releases++; f.releases == 1 {
		return false, errors.New("unmount: resource busy")
	}
	return false, nil
}

// An Attach that fails after FSKit made the mount keeps the attachment served until its rollback unmounts, so the
// command that returns at the failure ends the servers under a mount that is still there.
func TestAttachFailureKeepsTheCommandRunningUntilReleaseSucceeds(t *testing.T) {
	t.Parallel()
	tr := &failedAttach{}
	retry := make(chan struct{})
	done := make(chan error, 1)
	go func() { _, err := attachOrRelease(t.Context(), tr, transport.Workspace{}, retry); done <- err }()
	select {
	case err := <-done:
		t.Fatalf("the command ended with %v while Release failed", err)
	case retry <- struct{}{}:
	}
	if err := <-done; err == nil || !strings.Contains(err.Error(), "no extension") || tr.releases != 2 {
		t.Fatalf("attach = %v after %d releases, want the attach error after 2", err, tr.releases)
	}
}

func (f *failedAttach) Remove(context.Context, transport.Workspace) error { return nil }
