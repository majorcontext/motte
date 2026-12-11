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
	var dirs []store.Entry
	for d := range dirCount {
		var files []store.Entry
		for f := range perDir {
			blob := put(t, &objs, gitpack.Blob, []byte(fmt.Sprintf("file %d %d\n", d, f)))
			files = append(files, store.Entry{Name: fmt.Sprintf("f%03d", f), Mode: 0o100644, SHA: blob})
		}
		sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })
		sub := put(t, &objs, gitpack.Tree, store.EncodeTree(files))
		dirs = append(dirs, store.Entry{Name: fmt.Sprintf("d%02d", d), Mode: 0o40000, SHA: sub})
	}
	sort.Slice(dirs, func(i, j int) bool { return dirs[i].Name < dirs[j].Name })
	root := put(t, &objs, gitpack.Tree, store.EncodeTree(dirs))
	base := put(t, &objs, gitpack.Commit, []byte(fmt.Sprintf("tree %s\nauthor a <a@x> 1700000000 +0000\ncommitter a <a@x> 1700000000 +0000\n\nm\n", root)))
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
		more, _ := filepath.Glob(filepath.Join(servers+"-phases", "*.pid"))
		pids = append(pids, more...)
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
	dirty := func() {
		dirtyRound++
		for f := range 10 {
			p := filepath.Join(ws, "d00", fmt.Sprintf("f%03d", f))
			mustf(t, os.WriteFile(p, []byte(fmt.Sprintf("dirty %d %d\n", dirtyRound, f)), 0o644), "dirty a file")
		}
	}
	say("%-8s %-6s %-7s %9s %9s  daemon requests per command (count, mean ms)", "command", "mode", "tree", "p50", "p90")
	for _, args := range [][]string{{"log", "--no-graph", "-T", "commit_id"}, {"log", "--ignore-working-copy", "--no-graph", "-T", "commit_id"}, {"status"}, {"diff", "--stat"}} {
		for _, treeState := range []string{"clean", "dirty10"} {
			for _, served := range []bool{false, true} {
				for f := range 10 {
					p := filepath.Join(ws, "d00", fmt.Sprintf("f%03d", f))
					mustf(t, os.WriteFile(p, []byte(fmt.Sprintf("file 0 %d\n", f)), 0o644), "restore a file")
				}
				runJJ(false, "status")
				runJJ(served, args...)
				before := px.snapshot()
				servedBefore := servedCount(servers)
				var walls []time.Duration
				for range runs {
					if treeState == "dirty10" {
						dirty()
					}
					start := time.Now()
					runJJ(served, args...)
					walls = append(walls, time.Since(start))
				}
				after := px.snapshot()
				if served && servedCount(servers)-servedBefore < runs {
					t.Fatalf("the server ran %d of %d commands of %v", servedCount(servers)-servedBefore, runs, args)
				}
				mode := "local"
				if served {
					mode = "served"
				}
				var ops []string
				for k, v := range after {
					n := v.n - before[k].n
					if n == 0 {
						continue
					}
					mean := float64((v.total - before[k].total).Microseconds()) / float64(n) / 1000
					ops = append(ops, fmt.Sprintf("%s %.1f %.2f", k, float64(n)/runs, mean))
				}
				sort.Strings(ops)
				say("%-8s %-6s %-7s %9v %9v  %s", strings.Join(args[:min(len(args), 2)], " "), mode, treeState, percentile(walls, 0.5).Round(10*time.Microsecond), percentile(walls, 0.9).Round(10*time.Microsecond), strings.Join(ops, "; "))
			}
		}
	}
	phases := filepath.Join(tmp, "phases.log")
	mono := func() int64 {
		var ts unix.Timespec
		_ = unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts)
		return ts.Nano()
	}
	runJJ(false, "status")
	for _, pick := range []string{"served", "dirty"} {
		_ = os.Remove(phases)
		sums := map[string][]time.Duration{}
		for i := range runs + 5 {
			if pick == "dirty" {
				dirty()
			}
			c := testcount.Command(t, jj, "log", "--no-graph", "-T", "commit_id", "--color=never")
			c.Dir = ws
			c.Env = append(os.Environ(), "JJ_CONFIG="+cfg, "MOTTE_JJ_SERVER=eager", "MOTTE_JJ_SERVER_DIR="+servers+"-phases", "MOTTE_JJ_SERVER_IDLE_SECS=600", "MOTTE_JJ_TIMING="+phases)
			_ = os.Remove(phases)
			g0 := mono()
			out, err := c.CombinedOutput()
			g1 := mono()
			mustf(t, err, "timed jj: "+string(out))
			if i < 5 {
				continue
			}
			raw, _ := os.ReadFile(phases)
			at := map[string]int64{"g0": g0, "g1": g1}
			for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
				for _, f := range strings.Fields(line)[1:] {
					k, v, _ := strings.Cut(f, "=")
					var n int64
					fmt.Sscan(v, &n)
					at[k] = n
				}
			}
			span := func(name, a, b string) {
				if at[a] != 0 && at[b] != 0 {
					sums[name] = append(sums[name], time.Duration(at[b]-at[a]))
				}
			}
			span("1 fork+exec to main of jj-full", "g0", "c_main")
			span("2 main to try_client", "c_main", "c_try")
			span("3 prepare (checks, env digest)", "c_try", "c_prep")
			span("4 connect to reply, whole exchange", "c_prep", "c_reply")
			span("4a  server: request read to accepted", "s_req", "s_acc")
			span("4b  server: accepted to fds received", "s_acc", "s_fds")
			span("4c  server: fds received to command start (stdio, thread, chdir)", "s_fds", "s_run")
			span("4d  server: the command", "s_run", "s_ran")
			span("4e  server: restore and join to published", "s_ran", "s_published")
			span("4f  server: reply written", "s_published", "s_replied")
			span("4g  server: drop of parked state", "s_replied", "s_dropped")
			span("4x  client wait for the server before its request is read", "c_prep", "s_req")
			span("4y  server reply written to client reply read", "s_replied", "c_reply")
			span("5 reply to wait return of the test", "c_reply", "g1")
			span("0 total wall", "g0", "g1")
			span("k1 run_with to cwd (ui, args, clap)", "s_run", "k_run_with")
			span("k2 cwd to config resolved", "k_cwd", "k_config")
			span("k3 settings, command helper data", "k_config", "k_settings")
			span("k4 dispatch hooks to command start", "k_settings", "k_dispatch0")
			span("k5 command (dispatch0 to dispatch1)", "k_dispatch0", "k_dispatch1")
			span("k6 after dispatch to result handled (output)", "k_dispatch1", "k_run_done")
			span("c1 load_workspace", "k_wsh0", "k_ws_loaded")
			span("c2 workspace_environment", "k_ws_loaded", "k_env")
			span("c3 git lock", "k_env", "k_lock")
			span("c4 resolve_operation", "k_res0", "k_res1")
			span("c5 load_at (repo at op)", "k_res1", "k_loadat")
			span("c6 trunk alias check", "k_loadat", "k_trunk")
			span("c7 WorkspaceCommandHelper::new to loaded", "k_trunk", "k_loaded")
			span("c8 snapshot_impl (all)", "k_loaded", "k_snap_done")
			span("w1 snapshot: syncfs", "w_start", "w_sync")
			span("w2 snapshot: settled load", "w_sync", "w_state")
			span("w3 snapshot: unchanged path (ignore, token)", "w_state", "w_unchanged")
			span("w4 snapshot: skip_roots", "w_state", "w_skip")
			span("w5 snapshot: dirty request", "w_skip", "w_dirty")
			span("w6 snapshot: overlay_items", "w_ov0", "w_items")
			span("w7 snapshot: file cache load", "w_items", "w_cache")
			span("w8 snapshot: build_tree", "w_cache", "w_built")
			span("w9 snapshot: save", "w_built", "w_saved")
		}
		var names []string
		for k := range sums {
			names = append(names, k)
		}
		sort.Strings(names)
		say("phases of one served clean log, %s tree, p50 p90 over %d runs (CLOCK_MONOTONIC across processes):", pick, runs)
		for _, k := range names {
			say("  %-70s %9v %9v", k, percentile(sums[k], 0.5).Round(10*time.Microsecond), percentile(sums[k], 0.9).Round(10*time.Microsecond))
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
