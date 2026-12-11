//go:build linux

package linux_test

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"go.majorcontext.com/tools/testcount"
	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/testserver"
	"go.majorcontext.com/motte/volume"
)

const perfEnv = "MOTTE_TEST_PERFJJ"

type opStat struct {
	n     int
	total time.Duration
}

type countingProxy struct {
	mu     sync.Mutex
	ops    map[string]*opStat
	conns  []net.Conn
	closed bool
}

func (p *countingProxy) snapshot() map[string]opStat {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := map[string]opStat{}
	for k, v := range p.ops {
		out[k] = *v
	}
	return out
}

func (p *countingProxy) record(op string, d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.ops[op]
	if s == nil {
		s = &opStat{}
		p.ops[op] = s
	}
	s.n++
	s.total += d
}

func (p *countingProxy) serve(l net.Listener, upstream string) {
	for {
		c, err := l.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			_ = c.Close()
			return
		}
		p.conns = append(p.conns, c)
		p.mu.Unlock()
		go p.pipe(c, upstream)
	}
}

func (p *countingProxy) closeAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for _, c := range p.conns {
		_ = c.Close()
	}
}

type pendingRequest struct {
	op string
	at time.Time
}

func (p *countingProxy) pipe(c net.Conn, upstream string) {
	defer c.Close()
	u, err := net.Dial("unix", upstream)
	if err != nil {
		return
	}
	defer u.Close()
	var qmu sync.Mutex
	var queue []pendingRequest
	go func() {
		r := bufio.NewReaderSize(c, 1<<20)
		for {
			line, err := r.ReadBytes('\n')
			if len(line) > 0 {
				var v struct {
					Op string `json:"op"`
				}
				op := "other"
				if json.Unmarshal(line, &v) == nil && v.Op != "" {
					op = v.Op
				}
				qmu.Lock()
				queue = append(queue, pendingRequest{op, time.Now()})
				qmu.Unlock()
				if _, werr := u.Write(line); werr != nil {
					return
				}
			}
			if err != nil {
				if uc, ok := u.(*net.UnixConn); ok {
					_ = uc.CloseWrite()
				}
				return
			}
		}
	}()
	r := bufio.NewReaderSize(u, 1<<20)
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 {
			qmu.Lock()
			op, at := "unmatched", time.Now()
			if len(queue) > 0 {
				op, at = queue[0].op, queue[0].at
				queue = queue[1:]
			}
			qmu.Unlock()
			p.record(op, time.Since(at))
			if _, werr := c.Write(line); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func servedCount(dir string) int {
	files, _ := filepath.Glob(filepath.Join(dir, "*.served"))
	total := 0
	for _, f := range files {
		var n int
		if b, err := os.ReadFile(f); err == nil {
			fmt.Sscan(string(b), &n)
		}
		total += n
	}
	return total
}

func percentile(d []time.Duration, q float64) time.Duration {
	s := append([]time.Duration(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[int(float64(len(s)-1)*q)]
}

// TestPerfJJSnapshotCommandsOverARealDaemon is a measurement, not a check: it runs only when
// MOTTE_TEST_PERFJJ is set, so no plain `go test` and no budget check runs it.
func TestPerfJJSnapshotCommandsOverARealDaemon(t *testing.T) {
	t.Parallel()
	if os.Getenv(perfEnv) == "" {
		t.Skip(perfEnv + " is unset")
	}
	if os.Geteuid() != 0 {
		t.Fatal("the measurement mounts FUSE and overlayfs and needs root")
	}
	if os.Getenv("MOTTE_TEST_JJ") == "" || os.Getenv("MOTTE_TEST_VFSD") == "" {
		t.Fatal("MOTTE_TEST_JJ and MOTTE_TEST_VFSD name the binaries to measure")
	}
	jj := binary(t, "MOTTE_TEST_JJ", "")
	vfsd := binary(t, "MOTTE_TEST_VFSD", "go.majorcontext.com/motte/cmd/motte-vfsd")

	const repo = "gh:acme/widgets"
	srv := testserver.Start(t)
	op := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)))
	_, err := op.Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo})
	mustf(t, err, "claim")
	nodeGrant := srv.NodeGrant(t, "w1", 1, repo)
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant(nodeGrant)}

	const dirCount, perDir = 20, 100
	var objs []gitpack.Object
	seen := map[gitpack.SHA]bool{}
	putOnce := func(typ gitpack.Type, data []byte) gitpack.SHA {
		h := gitpack.Hash(typ, data)
		if !seen[h] {
			seen[h] = true
			objs = append(objs, gitpack.Object{Type: typ, Data: data})
		}
		return h
	}
	all := make([][]store.Entry, dirCount)
	for d := range dirCount {
		for f := range perDir {
			blob := putOnce(gitpack.Blob, []byte(fmt.Sprintf("file %d %d\n", d, f)))
			all[d] = append(all[d], store.Entry{Name: fmt.Sprintf("f%03d", f), Mode: 0o100644, SHA: blob})
		}
	}
	tree := func() gitpack.SHA {
		var dirs []store.Entry
		for d := range dirCount {
			sub := putOnce(gitpack.Tree, store.EncodeTree(all[d]))
			dirs = append(dirs, store.Entry{Name: fmt.Sprintf("d%02d", d), Mode: 0o40000, SHA: sub})
		}
		sort.Slice(dirs, func(i, j int) bool { return dirs[i].Name < dirs[j].Name })
		return putOnce(gitpack.Tree, store.EncodeTree(dirs))
	}
	var commits []gitpack.SHA
	commit := func(parent string, msg string) {
		body := fmt.Sprintf("tree %s\n", tree())
		if parent != "" {
			body += "parent " + parent + "\n"
		}
		ts := 1700000000 + len(commits)
		body += fmt.Sprintf("author a <a@x> %d +0000\ncommitter a <a@x> %d +0000\n\n%s\n", ts, ts, msg)
		commits = append(commits, putOnce(gitpack.Commit, []byte(body)))
	}
	commit("", "m")
	for i := 1; i <= 60; i++ {
		for f := range 5 {
			all[10][f].SHA = putOnce(gitpack.Blob, []byte(fmt.Sprintf("rev %d %d\n", i, f)))
		}
		if i == 30 {
			for d, n := range map[int]int{11: 100, 12: 100, 13: 50} {
				for f := range n {
					all[d][f].SHA = putOnce(gitpack.Blob, []byte(fmt.Sprintf("big %d %d\n", d, f)))
				}
			}
		}
		commit(commits[i-1].String(), fmt.Sprintf("change %d", i))
	}
	base := commits[len(commits)-1]
	oldCommit, bigCommit := commits[1].String(), commits[30].String()
	mustf(t, st.PutObjects(t.Context(), objs), "put the base")

	tmp, err := os.MkdirTemp("", "perfjj")
	mustf(t, err, "state dir")
	t.Cleanup(func() { _ = os.RemoveAll(tmp) })
	lower, upper, work, ws := filepath.Join(tmp, "lower"), filepath.Join(tmp, "upper"), filepath.Join(tmp, "work"), filepath.Join(tmp, "ws")
	for _, d := range []string{lower, upper, work, ws} {
		mustf(t, os.MkdirAll(d, 0o755), "mkdir %s", d)
	}
	ctlDir := filepath.Join(tmp, "ctl")
	mustf(t, os.Mkdir(ctlDir, 0o700), "ctl dir")
	sock, proxySock := filepath.Join(ctlDir, "s"), filepath.Join(ctlDir, "p")

	cmd := testcount.Command(t, vfsd, "mount", "-api", srv.URL, "-commit", base.String(), "-workspace", "w1", "-repo", repo,
		"-epoch", "1", "-cache", filepath.Join(tmp, "cache"), "-mnt", lower, "-upper", upper, "-ctl-sock", sock,
		"-uid", "0", "-gid", "0")
	cmd.Env = append(os.Environ(), volume.GrantEnv+"="+nodeGrant)
	stderr, err := cmd.StderrPipe()
	mustf(t, err, "stderr")
	mustf(t, cmd.Start(), "start motte-vfsd mount")
	exited := make(chan struct{})
	var waitErr error
	go func() { waitErr = cmd.Wait(); close(exited) }()
	t.Cleanup(func() {
		_ = syscall.Unmount(ws, syscall.MNT_DETACH)
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-exited:
		case <-time.After(30 * time.Second): //lint:allow wallclock the daemon is another process that no bubble can hold
			_ = cmd.Process.Kill()
			<-exited
		}
		_ = syscall.Unmount(lower, syscall.MNT_DETACH)
	})
	scan := bufio.NewScanner(stderr)
	for ready := false; !ready; {
		if !scan.Scan() {
			_ = cmd.Process.Kill()
			<-exited
			t.Fatalf("motte-vfsd ended before it mounted: %v", waitErr)
		}
		ready = strings.Contains(scan.Text(), `"msg":"mounted"`)
	}
	go func() {
		for scan.Scan() {
		}
	}()
	opts := "lowerdir=" + lower + ",upperdir=" + upper + ",workdir=" + work + ",redirect_dir=on,metacopy=on,index=off,xino=off,nfs_export=off"
	mustf(t, syscall.Mount("overlay", ws, "overlay", 0, opts), "mount the overlay")

	px := &countingProxy{ops: map[string]*opStat{}}
	l, err := net.Listen("unix", proxySock)
	mustf(t, err, "listen on the proxy socket")
	t.Cleanup(func() {
		_ = l.Close()
		px.closeAll()
	})
	go px.serve(l, sock)

	cfg := filepath.Join(tmp, "jj.toml")
	mustf(t, os.WriteFile(cfg, []byte("[user]\nname = \"t\"\nemail = \"t@example.test\"\n"), 0o600), "jj config")
	servers := filepath.Join(tmp, "servers")
	mustf(t, os.Mkdir(servers, 0o700), "server dir")
	t.Cleanup(func() {
		pids, _ := filepath.Glob(filepath.Join(servers, "*.pid"))
		for _, p := range pids {
			var pid int
			if b, err := os.ReadFile(p); err == nil {
				fmt.Sscan(string(b), &pid)
			}
			if pid > 0 {
				_ = syscall.Kill(pid, syscall.SIGTERM)
			}
		}
	})
	runJJ := func(served bool, args ...string) {
		t.Helper()
		full := append(append([]string(nil), args...), "--color=never")
		c := testcount.Command(t, jj, full...)
		c.Dir = ws
		c.Env = append(os.Environ(), "JJ_CONFIG="+cfg, "MOTTE_JJ_SERVER=off")
		if served {
			c.Env = append(c.Env, "MOTTE_JJ_SERVER=eager", "MOTTE_JJ_SERVER_DIR="+servers, "MOTTE_JJ_SERVER_IDLE_SECS=600")
		}
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("jj %v: %v\n%s", args, err, out)
		}
	}
	runJJ(false, "motte", "init", "--sock", proxySock, "--mount", ws, "--commit", base.String(), "--jj-root", filepath.Join(tmp, "jjroot"))
	runJJ(false, "status")

	var summary strings.Builder
	say := func(format string, a ...any) {
		line := fmt.Sprintf(format, a...)
		t.Log(line)
		summary.WriteString(line + "\n")
	}

	fd, err := os.Open(ws)
	mustf(t, err, "open the mount")
	var syncs []time.Duration
	for range 30 {
		start := time.Now()
		if err := unix.Syncfs(int(fd.Fd())); err != nil {
			t.Fatalf("syncfs: %v", err)
		}
		syncs = append(syncs, time.Since(start))
	}
	_ = fd.Close()
	say("syncfs of the workspace mount, 30 calls: p50 %v p90 %v max %v", percentile(syncs, 0.5), percentile(syncs, 0.9), percentile(syncs, 1))

	const runs = 40
	var starts []time.Duration
	for range runs {
		start := time.Now()
		runJJ(false, "--version")
		starts = append(starts, time.Since(start))
	}
	say("jj --version, no repo, the cost of the process start and exit: p50 %v p90 %v", percentile(starts, 0.5).Round(10*time.Microsecond), percentile(starts, 0.9).Round(10*time.Microsecond))
	var puts []time.Duration
	for i := range 30 {
		var batch []gitpack.Object
		for j := range 14 {
			batch = append(batch, gitpack.Object{Type: gitpack.Blob, Data: []byte(fmt.Sprintf("put probe %d %d\n", i, j))})
		}
		start := time.Now()
		mustf(t, st.PutObjects(t.Context(), batch), "put objects")
		puts = append(puts, time.Since(start))
	}
	say("PutObjects of 14 small blobs to the store over HTTP, the part of a putbatch of the daemon that leaves the node: p50 %v p90 %v", percentile(puts, 0.5).Round(10*time.Microsecond), percentile(puts, 0.9).Round(10*time.Microsecond))
	dirtyRound := 0
	_ = func() {
		dirtyRound++
		for f := range 10 {
			p := filepath.Join(ws, "d00", fmt.Sprintf("f%03d", f))
			mustf(t, os.WriteFile(p, []byte(fmt.Sprintf("dirty %d %d\n", dirtyRound, f)), 0o644), "dirty a file")
		}
	}
	serverDirs := map[string]string{}
	for _, k := range []string{"off", "on"} {
		d := filepath.Join(tmp, "servers-"+k)
		mustf(t, os.Mkdir(d, 0o700), "server dir")
		serverDirs[k] = d
		t.Cleanup(func() {
			pids, _ := filepath.Glob(filepath.Join(d, "*.pid"))
			for _, p := range pids {
				var pid int
				if b, err := os.ReadFile(p); err == nil {
					fmt.Sscan(string(b), &pid)
				}
				if pid > 0 {
					_ = syscall.Kill(pid, syscall.SIGTERM)
				}
			}
		})
	}
	runKeep := func(keep string, served bool, args ...string) {
		t.Helper()
		full := append(append([]string(nil), args...), "--color=never")
		c := testcount.Command(t, jj, full...)
		c.Dir = ws
		c.Env = append(os.Environ(), "JJ_CONFIG="+cfg, "MOTTE_JJ_SERVER=off", "MOTTE_JJ_KEEP="+keep)
		if served {
			c.Env = append(c.Env, "MOTTE_JJ_SERVER=eager", "MOTTE_JJ_SERVER_DIR="+serverDirs[keep], "MOTTE_JJ_SERVER_IDLE_SECS=600")
		}
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("jj %v: %v\n%s", args, err, out)
		}
	}
	var oldPaths []string
	for f := range 100 {
		oldPaths = append(oldPaths, fmt.Sprintf("d00/f%03d", f))
	}
	say("%-10s %-4s %4s %9s %9s %9s  daemon requests per command (count)", "command", "keep", "n", "p25", "p50", "p90")
	cmds := []struct {
		name string
		args []string
	}{
		{"log-p-50", []string{"log", "-p", "--no-graph", "-r", "ancestors(@-, 50)"}},
		{"diff-big", []string{"diff", "-r", bigCommit, "--git"}},
		{"file-show", append([]string{"file", "show", "-r", oldCommit}, oldPaths...)},
		{"show-big", []string{"show", bigCommit, "--git"}},
	}
	const pairs = 60
	for _, cmd := range cmds {
		runKeep("off", true, "status")
		runKeep("off", true, cmd.args...)
		runKeep("on", true, cmd.args...)
		walls := map[string][]time.Duration{}
		counts := map[string]map[string]int{"off": {}, "on": {}}
		for i := range pairs {
			order := []string{"off", "on"}
			if i%2 == 1 {
				order = []string{"on", "off"}
			}
			for _, keep := range order {
				before := px.snapshot()
				start := time.Now()
				runKeep(keep, true, cmd.args...)
				walls[keep] = append(walls[keep], time.Since(start))
				for k, v := range px.snapshot() {
					counts[keep][k] += v.n - before[k].n
				}
			}
		}
		for _, keep := range []string{"off", "on"} {
			var ops []string
			for k, n := range counts[keep] {
				if n > 0 {
					ops = append(ops, fmt.Sprintf("%s %.1f", k, float64(n)/pairs))
				}
			}
			sort.Strings(ops)
			w := walls[keep]
			say("%-10s %-4s %4d %9v %9v %9v  %s", cmd.name, keep, len(w), percentile(w, 0.25).Round(10*time.Microsecond), percentile(w, 0.5).Round(10*time.Microsecond), percentile(w, 0.9).Round(10*time.Microsecond), strings.Join(ops, "; "))
		}
	}
	if path := os.Getenv("GITHUB_STEP_SUMMARY"); path != "" {
		f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o644)
		if err == nil {
			fmt.Fprintf(f, "```\n%s```\n", summary.String())
			_ = f.Close()
		}
	}
}
