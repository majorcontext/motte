//go:build linux

package linux_test

import (
	"bufio"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/volume"
)

// jjWorkspace is a workspace on a node: a kernel overlay over a mount of motte-vfsd, with a jj repo that uses its
// control socket.
type jjWorkspace struct {
	ws, lower string
	command   func(args ...string) *exec.Cmd
	jj        func(args ...string) string
	daemon    *exec.Cmd
	exited    chan struct{}
	waitErr   error
	stopped   bool
}

func startWorkspace(t *testing.T, vfsd, jj, url, repo, base, nodeGrant string, init ...string) *jjWorkspace {
	t.Helper()
	tmp, err := os.MkdirTemp("", "compat")
	mustf(t, err, "state dir")
	t.Cleanup(func() {
		if err := os.RemoveAll(tmp); err != nil {
			t.Errorf("remove the state dir: %v", err)
		}
	})
	lower, upper, work, ws := filepath.Join(tmp, "lower"), filepath.Join(tmp, "upper"), filepath.Join(tmp, "work"), filepath.Join(tmp, "ws")
	for _, d := range []string{lower, upper, work, ws} {
		mustf(t, os.MkdirAll(d, 0o755), "mkdir %s", d)
	}
	ctlDir := filepath.Join(tmp, "ctl")
	mustf(t, os.Mkdir(ctlDir, 0o700), "ctl dir")
	sock := filepath.Join(ctlDir, "s")

	cmd := testcount.Command(t, vfsd, "mount", "-api", url, "-commit", base, "-workspace", "w1", "-repo", repo,
		"-epoch", "1", "-cache", filepath.Join(tmp, "cache"), "-mnt", lower, "-upper", upper, "-ctl-sock", sock,
		"-uid", "0", "-gid", "0")
	cmd.Env = append(os.Environ(), volume.GrantEnv+"="+nodeGrant)
	stderr, err := cmd.StderrPipe()
	mustf(t, err, "stderr")
	mustf(t, cmd.Start(), "start motte-vfsd mount")
	w := &jjWorkspace{ws: ws, lower: lower, daemon: cmd, exited: make(chan struct{})}
	go func() { w.waitErr = cmd.Wait(); close(w.exited) }()
	t.Cleanup(func() {
		if !w.stopped {
			_ = syscall.Unmount(ws, syscall.MNT_DETACH)
			_ = cmd.Process.Signal(syscall.SIGTERM)
			<-w.exited
		}
		_ = syscall.Unmount(lower, syscall.MNT_DETACH)
	})
	log := bufio.NewScanner(stderr)
	for ready := false; !ready; {
		if !log.Scan() {
			<-w.exited
			t.Fatalf("motte-vfsd ended before it mounted: %v", w.waitErr)
		}
		ready = strings.Contains(log.Text(), `"msg":"mounted"`)
	}
	go func() {
		for log.Scan() {
		}
	}()
	opts := "lowerdir=" + lower + ",upperdir=" + upper + ",workdir=" + work + ",redirect_dir=on,metacopy=on,index=off,xino=off,nfs_export=off"
	mustf(t, syscall.Mount("overlay", ws, "overlay", 0, opts), "mount the overlay")

	cfg := filepath.Join(tmp, "jj.toml")
	mustf(t, os.WriteFile(cfg, []byte("[user]\nname = \"t\"\nemail = \"t@example.test\"\n"), 0o600), "jj config")
	w.command = func(args ...string) *exec.Cmd {
		c := testcount.Command(t, jj, append([]string{"--color=never"}, args...)...)
		c.Dir, c.Env = ws, append(os.Environ(), "JJ_CONFIG="+cfg)
		return c
	}
	w.jj = func(args ...string) string {
		out, err := w.command(args...).CombinedOutput()
		if err != nil {
			t.Fatalf("jj %v: %v\n%s", args, err, out)
		}
		return string(out)
	}
	w.jj(append([]string{"motte", "init", "--sock", sock, "--mount", ws, "--commit", base, "--jj-root", filepath.Join(tmp, "jjroot")}, init...)...)
	return w
}

func (w *jjWorkspace) stop(t *testing.T) {
	t.Helper()
	mustf(t, syscall.Unmount(w.ws, 0), "unmount the overlay")
	mustf(t, w.daemon.Process.Signal(syscall.SIGTERM), "stop motte-vfsd")
	<-w.exited
	w.stopped = true
	mustf(t, w.waitErr, "motte-vfsd after SIGTERM")
}
