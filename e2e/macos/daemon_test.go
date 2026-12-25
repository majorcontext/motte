//go:build darwin

package macos_test

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"go.majorcontext.com/tools/testcount"
	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
	"go.majorcontext.com/motte/testserver"
	"go.majorcontext.com/motte/volume"
)

// daemon is a workspace on a test server with a base commit of one file, and the command line of the motte-vfsd that
// mounts it. start runs the command, and runs it again for a restart on the same state.
type daemon struct {
	t                  *testing.T
	st                 *store.HTTPStore
	base, grant        string
	vfsd, tmp, mnt     string
	sock, repo, server string
	// behind is the directory that the mount table lists for the mount point.
	behind string
}

func newDaemon(t *testing.T) *daemon {
	t.Helper()
	d := &daemon{t: t, repo: "gh:acme/widgets"}
	srv := testserver.Start(t)
	d.server = srv.URL
	op := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)), client.WithBudget(0))
	_, err := op.Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: d.repo})
	mustf(t, err, "claim")
	d.grant = srv.NodeGrant(t, "w1", 1, d.repo)
	d.st = &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant(d.grant)}
	blob := gitpack.Object{Type: gitpack.Blob, Data: []byte("K")}
	meta := gitpack.Object{Type: gitpack.Blob, Data: []byte("meta")}
	inner := gitpack.Object{Type: gitpack.Tree, Data: store.EncodeTree([]store.Entry{
		{Name: "inner", Mode: 0o100644, SHA: gitpack.Hash(blob.Type, blob.Data)},
	})}
	root := gitpack.Object{Type: gitpack.Tree, Data: store.EncodeTree([]store.Entry{
		{Name: "._tracked", Mode: 0o100644, SHA: gitpack.Hash(meta.Type, meta.Data)},
		{Name: "keep", Mode: 0o100644, SHA: gitpack.Hash(blob.Type, blob.Data)},
		{Name: "skipped", Mode: 0o40000, SHA: gitpack.Hash(inner.Type, inner.Data)},
	})}
	commit := gitpack.Object{Type: gitpack.Commit, Data: []byte(fmt.Sprintf("tree %s\nauthor a <a@x> 1700000000 +0000\ncommitter a <a@x> 1700000000 +0000\n\nm\n", gitpack.Hash(root.Type, root.Data)))}
	mustf(t, d.st.PutObjects(t.Context(), []gitpack.Object{blob, meta, inner, root, commit}), "put the base")
	d.base = gitpack.Hash(commit.Type, commit.Data).String()

	d.vfsd = vfsdBinary(t)
	d.tmp = t.TempDir()
	d.mnt = filepath.Join(d.tmp, "mnt")
	resolved, err := filepath.EvalSymlinks(d.tmp)
	mustf(t, err, "resolve the temporary directory")
	d.behind = filepath.Join(resolved, "mnt")
	ctlDir, err := os.MkdirTemp("", "c")
	mustf(t, err, "ctl dir")
	t.Cleanup(func() { _ = os.RemoveAll(ctlDir) })
	d.sock = filepath.Join(ctlDir, "s")
	return d
}

// command is the mount-nfs command line of the daemon.
func (d *daemon) command(t *testing.T) *exec.Cmd {
	t.Helper()
	cmd := testcount.Command(t, d.vfsd, "mount-nfs", "-api", d.server, "-commit", d.base, "-workspace", "w1", "-repo", d.repo,
		"-epoch", "1", "-state", filepath.Join(d.tmp, "state"), "-cache", filepath.Join(d.tmp, "cache"), "-mnt", d.mnt, "-ctl-sock", d.sock)
	cmd.Env = append(os.Environ(), volume.GrantEnv+"="+d.grant)
	return cmd
}

// start runs mount-nfs and returns after it logged the mount. The channel receives the result of Wait.
func (d *daemon) start(t *testing.T) (*exec.Cmd, <-chan error) {
	t.Helper()
	cmd := d.command(t)
	stderr, err := cmd.StderrPipe()
	mustf(t, err, "stderr")
	mustf(t, cmd.Start(), "start mount-nfs")
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		if nfsMounted(d.behind) {
			_ = exec.Command("/sbin/umount", "-f", d.behind).Run()
		}
	})
	log := bufio.NewScanner(stderr)
	for ready := false; !ready; {
		if !log.Scan() {
			transporttest.SkipOrFail(t, "MOTTE_TEST_REQUIRE_NFS", fmt.Sprintf("mount-nfs ended before it mounted: %v", <-exited))
		}
		ready = strings.Contains(log.Text(), `"msg":"mounted"`)
	}
	go func() {
		for log.Scan() {
		}
	}()
	return cmd, exited
}

// ask sends one request line to the control socket and decodes the answer into out.
func (d *daemon) ask(t *testing.T, request string, out any) {
	t.Helper()
	c, err := net.Dial("unix", d.sock)
	mustf(t, err, "dial the control socket")
	defer c.Close()
	_, err = c.Write([]byte(request + "\n"))
	mustf(t, err, "send %s", request)
	mustf(t, json.NewDecoder(c).Decode(out), "decode the answer to %s", request)
}

// nfsMounted reports whether the mount table lists dir, without touching dir.
func nfsMounted(dir string) bool {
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

var (
	buildOnce sync.Once
	vfsdPath  string
	vfsdErr   error
)

// vfsdBinary builds motte-vfsd once for the package. TestMain removes the directory of the binary.
func vfsdBinary(t *testing.T) string {
	t.Helper()
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "vfsd")
		if err != nil {
			vfsdErr = err
			return
		}
		vfsdPath = filepath.Join(dir, "motte-vfsd")
		if out, err := testcount.Command(t, "go", "build", "-o", vfsdPath, "go.majorcontext.com/motte/cmd/motte-vfsd").CombinedOutput(); err != nil {
			vfsdErr = fmt.Errorf("build motte-vfsd: %v\n%s", err, out)
		}
	})
	if vfsdErr != nil {
		t.Fatal(vfsdErr)
	}
	return vfsdPath
}
