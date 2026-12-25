//go:build linux

package linux_test

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"go.majorcontext.com/tools/testcount"

	"go.majorcontext.com/motte/api"
	"go.majorcontext.com/motte/client"
	"go.majorcontext.com/motte/internal/gitpack"
	"go.majorcontext.com/motte/internal/vfs/store"
	"go.majorcontext.com/motte/internal/vfs/transport/transporttest"
	"go.majorcontext.com/motte/testserver"
	"go.majorcontext.com/motte/volume"
)

type takeoverRig struct {
	api, repo, grant, commit string
	dir, mnt, upper, ctl     string
	ctlArg                   string
	handoffArg, nodeLogArg   string
	reads                    atomic.Int64
	hops                     atomic.Int64
}

// bigSize is four readStep ranges, the most that one rig reads, and 2 MiB of tail room, so that no read passes the end.
// Each rig uploads the file to its own server, and under -race the upload costs seconds of CPU for every 16 MiB, which
// eight parallel rigs turn into the whole time of a test.
const bigSize = 6 << 20

var bigBody = sync.OnceValue(func() []byte {
	b := make([]byte, bigSize)
	for i := range b {
		b[i] = byte(i*31 + i>>10)
	}
	return b
})

func newTakeoverRig(t *testing.T) *takeoverRig {
	t.Helper()
	if os.Geteuid() != 0 {
		transporttest.SkipOrFail(t, requireEnv, "the test mounts FUSE and needs root")
	}
	const repo = "gh:acme/widgets"
	srv := testserver.Start(t)
	op := client.New(srv.URL, client.StaticGrant(srv.OperatorGrant(t)), client.WithBudget(0))
	_, err := op.Claim(t.Context(), "w1", api.ClaimRequest{Epoch: 1, Owner: "o", Repo: repo})
	mustf(t, err, "claim")
	grant := srv.NodeGrant(t, "w1", 1, repo)
	st := &store.HTTPStore{BaseURL: srv.URL, Grant: client.StaticGrant(grant)}
	var objs []gitpack.Object
	blob := put(t, &objs, gitpack.Blob, []byte("hello"))
	big := put(t, &objs, gitpack.Blob, bigBody())
	root := put(t, &objs, gitpack.Tree, store.EncodeTree([]store.Entry{{Name: "BIG", Mode: 0o100644, SHA: big}, {Name: "README", Mode: 0o100644, SHA: blob}}))
	base := put(t, &objs, gitpack.Commit, []byte(fmt.Sprintf("tree %s\nauthor a <a@x> 1700000000 +0000\ncommitter a <a@x> 1700000000 +0000\n\nm\n", root)))
	mustf(t, st.PutObjects(t.Context(), objs), "put the base")
	first := &takeoverRig{api: srv.URL, repo: repo, grant: grant, commit: base.String()}
	return first.sibling(t)
}

// sibling makes a rig over the same store and the same commit with a state directory of its own: its mount, cache,
// upper directory and sockets are separate, and it adds no server.
func (r *takeoverRig) sibling(t *testing.T) *takeoverRig {
	t.Helper()
	dir, err := os.MkdirTemp("", "takeover")
	mustf(t, err, "state dir")
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	o := &takeoverRig{api: r.api, repo: r.repo, grant: r.grant, commit: r.commit, dir: dir,
		mnt: filepath.Join(dir, "mnt"), upper: filepath.Join(dir, "upper"), ctl: filepath.Join(dir, "ctl", "s")}
	for _, d := range []string{o.mnt, o.upper} {
		mustf(t, os.Mkdir(d, 0o755), "mkdir %s", d)
	}
	o.ctlArg = o.ctl
	mustf(t, os.Mkdir(filepath.Dir(o.ctl), 0o700), "ctl dir")
	t.Cleanup(func() { _ = syscall.Unmount(o.mnt, syscall.MNT_DETACH) })
	return o
}

type daemon struct {
	// cgroup is the one of the container, for a plugin.
	cgroup string
	name   string
	cmd    *exec.Cmd
	exited chan struct{}
	mu     sync.Mutex
	log    []string
	wake   chan struct{}
}

const dumpLines = 200

func (d *daemon) dump() string {
	d.mu.Lock()
	defer d.mu.Unlock()
	status := "still running"
	select {
	case <-d.exited:
		status = d.cmd.ProcessState.String()
	default:
	}
	return fmt.Sprintf("%s (%s):\n%s", d.name, status, strings.Join(d.log[max(0, len(d.log)-dumpLines):], "\n"))
}

func (r *takeoverRig) start(t *testing.T, name, bin string, takeover bool) *daemon {
	t.Helper()
	args := []string{"mount", "-api", r.api, "-commit", r.commit, "-workspace", "w1", "-repo", r.repo, "-epoch", "1",
		"-cache", filepath.Join(r.dir, "cache"), "-mnt", r.mnt, "-upper", r.upper, "-ctl-sock", r.ctlArg, "-uid", "0", "-gid", "0", "-fuse-intree"}
	if takeover {
		args = append(args, "-takeover")
	}
	if r.handoffArg != "" {
		args = append(args, "-handoff-sock", r.handoffArg, "-node-log", r.nodeLogArg)
	}
	cmd := testcount.Command(t, bin, args...)
	cmd.Dir = r.dir
	cmd.Env = append(os.Environ(), volume.GrantEnv+"="+r.grant)
	return spawn(t, name, cmd)
}

func spawn(t *testing.T, name string, cmd *exec.Cmd) *daemon {
	t.Helper()
	out, err := cmd.StdoutPipe()
	mustf(t, err, "stdout")
	cmd.Stderr = cmd.Stdout
	mustf(t, cmd.Start(), "start motte-vfsd")
	d := &daemon{name: name, cmd: cmd, exited: make(chan struct{}), wake: make(chan struct{}, 1)}
	go func() {
		sc := bufio.NewScanner(out)
		sc.Buffer(nil, 1<<20)
		for sc.Scan() {
			d.mu.Lock()
			d.log = append(d.log, sc.Text())
			d.mu.Unlock()
			select {
			case d.wake <- struct{}{}:
			default:
			}
		}
		_ = cmd.Wait()
		close(d.exited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-d.exited:
		case <-time.After(20 * time.Second): //lint:allow wallclock a daemon that ignores SIGTERM has no event to wait for
			_ = cmd.Process.Kill()
			select {
			case <-d.exited:
			case <-time.After(20 * time.Second): //lint:allow wallclock a process in uninterruptible sleep has no event
				t.Errorf("the killed daemon was not reaped: %s", d.name)
			}
		}
		if t.Failed() {
			t.Log(d.dump())
		}
	})
	return d
}

// waitLine returns the first log line from the cursor on that has the message msg, and whether the daemon logged one
// before it ended. The daemon ends only after the reader has queued its last line, so a line is never missed.
func (d *daemon) waitLine(t *testing.T, msg string, within time.Duration) (string, bool) {
	t.Helper()
	return d.waitMatch(t, `"msg":"`+msg+`"`, within)
}

func (d *daemon) waitMatch(t *testing.T, sub string, within time.Duration) (string, bool) {
	t.Helper()
	deadline := time.After(within) //lint:allow wallclock a hung mount has no event to wait for
	next := 0
	for {
		d.mu.Lock()
		for ; next < len(d.log); next++ {
			if strings.Contains(d.log[next], sub) {
				line := d.log[next]
				d.mu.Unlock()
				return line, true
			}
		}
		d.mu.Unlock()
		select {
		case <-d.wake:
		case <-d.exited:
			d.mu.Lock()
			more := next < len(d.log)
			d.mu.Unlock()
			if !more {
				return "", false
			}
		case <-deadline:
			t.Fatalf("timed out waiting for %q: %s", sub, d.dump())
		}
	}
}

func (d *daemon) mustLog(t *testing.T, msg string) string {
	t.Helper()
	line, ok := d.waitLine(t, msg, 90*time.Second)
	if !ok {
		t.Fatalf("motte-vfsd ended before it logged %q: %s", msg, d.dump())
	}
	return line
}

func (d *daemon) mustEnd(t *testing.T) {
	t.Helper()
	select {
	case <-d.exited:
	case <-time.After(90 * time.Second): //lint:allow wallclock the old process ends after SERVING and has no event
		t.Fatalf("the process did not end: %s", d.dump())
	}
}

func (r *takeoverRig) inode(t *testing.T) uint64 {
	t.Helper()
	var st syscall.Stat_t
	mustf(t, syscall.Stat(r.ctl, &st), "stat the control socket")
	return st.Ino
}

func (r *takeoverRig) whoami() error {
	_, err := r.instance()
	return err
}

func peerPID(c net.Conn) int {
	raw, err := c.(*net.UnixConn).SyscallConn()
	if err != nil {
		return -1
	}
	pid := -1
	_ = raw.Control(func(fd uintptr) {
		if u, err := syscall.GetsockoptUcred(int(fd), syscall.SOL_SOCKET, syscall.SO_PEERCRED); err == nil {
			pid = int(u.Pid)
		}
	})
	return pid
}

func (r *takeoverRig) instance() (string, error) {
	c, err := (&net.Dialer{Timeout: 20 * time.Second}).Dial("unix", r.ctl)
	if err != nil {
		return "", err
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(20 * time.Second))
	if _, err := c.Write([]byte(`{"op":"whoami"}` + "\n")); err != nil {
		return "", fmt.Errorf("%w (SO_PEERCRED listen-time pid %d)", err, peerPID(c))
	}
	line, err := bufio.NewReader(c).ReadBytes('\n')
	if err != nil {
		return "", fmt.Errorf("%w (SO_PEERCRED listen-time pid %d)", err, peerPID(c))
	}
	var a struct {
		Workspace string
		Instance  string
	}
	if err := json.Unmarshal(line, &a); err != nil || a.Workspace != "w1" {
		return "", fmt.Errorf("the answer is %q, %v (SO_PEERCRED listen-time pid %d)", line, err, peerPID(c))
	}
	return a.Instance, nil
}

type prober struct {
	ops, fails atomic.Int64
	stop       func()
	first      atomic.Value
}

func (p *prober) firstError() string {
	if v, ok := p.first.Load().(string); ok {
		return v
	}
	return "none"
}

// probe asks the control socket on new connections without a pause, and repeats a failed request once on a new
// connection as jj does for an idempotent request. A request that failed twice counts in fails. The prober ends with
// the test at the latest.
func (r *takeoverRig) probe(t *testing.T) *prober {
	t.Helper()
	quit, done, started := make(chan struct{}), make(chan struct{}), make(chan struct{})
	p := &prober{}
	var once, stopOnce sync.Once
	go func() {
		defer close(done)
		for {
			select {
			case <-quit:
				return
			default:
			}
			if err := r.whoami(); err != nil {
				at := time.Now()
				if err2 := r.whoami(); err2 != nil {
					p.first.CompareAndSwap(nil, fmt.Sprintf("%v, then %v, %s after the first", err, err2, time.Since(at)))
					p.fails.Add(1)
				}
			}
			p.ops.Add(1)
			once.Do(func() { close(started) })
		}
	}()
	p.stop = func() { stopOnce.Do(func() { close(quit); <-done }) }
	t.Cleanup(p.stop)
	<-started
	return p
}

func (r *takeoverRig) readable(t *testing.T) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(r.mnt, "README"))
	if err != nil || string(b) != "hello" {
		t.Fatalf("the mount reads %q, %v, want hello", b, err)
	}
}

type held struct {
	f   *os.File
	ino uint64
	r   *takeoverRig
}

func (r *takeoverRig) hold(t *testing.T) *held {
	t.Helper()
	f, err := os.Open(filepath.Join(r.mnt, "BIG"))
	mustf(t, err, "open BIG")
	var st syscall.Stat_t
	mustf(t, syscall.Fstat(int(f.Fd()), &st), "fstat BIG")
	return &held{f: f, ino: st.Ino, r: r}
}

const readStep = 1 << 20

// mustRead reads a range of the file through the handle that no read has touched before, so the read cannot come from
// the page cache and reaches the daemon that serves the handle. Each call of the rig takes the next range, so no hop
// reads a range that an earlier hop warmed.
func (h *held) mustRead(t *testing.T) {
	t.Helper()
	off := h.r.reads.Add(1) * readStep
	want := bigBody()[off : off+4096]
	type result struct {
		n     int
		err   error
		match bool
		ino   uint64
		serr  error
	}
	done := make(chan result, 1)
	go func() {
		buf := make([]byte, len(want))
		n, err := h.f.ReadAt(buf, off)
		var st syscall.Stat_t
		serr := syscall.Fstat(int(h.f.Fd()), &st)
		done <- result{n, err, string(buf) == string(want), st.Ino, serr}
	}()
	select {
	case res := <-done:
		if res.err != nil || res.n != len(want) || !res.match {
			t.Fatalf("a read of a new range through the handle that was open across the takeover gave %d bytes, %v, and the right bytes: %v", res.n, res.err, res.match)
		}
		if res.serr != nil || res.ino != h.ino {
			t.Fatalf("fstat through the handle gave inode %d, %v, want %d", res.ino, res.serr, h.ino)
		}
	case <-time.After(30 * time.Second): //lint:allow wallclock a hung mount answers no read and has no event
		t.Fatalf("a read of a new range through the handle did not end within 30s")
	}
}

// takeOver starts the next daemon with -takeover and checks each hop: the old process ends, a new connection to the
// control socket gets its answer, a file handle that was open across the hop reads, and the next daemon reports how
// long its promotion of the node cache waited.
func (r *takeoverRig) takeOver(t *testing.T, from *daemon, bin string, p *prober) (*daemon, bool) {
	t.Helper()
	handle := r.hold(t)
	defer handle.f.Close()
	var before int64
	if p != nil {
		before = p.ops.Load()
	}
	to := r.start(t, "the new process", bin, true)
	took := to.mustLog(t, "took over the mount")
	var tl struct {
		Listener bool `json:"control_listener"`
	}
	mustf(t, json.Unmarshal([]byte(took), &tl), "the line %q", took)
	to.mustLog(t, "mounted")
	from.mustEnd(t)
	if line, ok := to.waitLine(t, "the node cache is promoted", 60*time.Second); !ok {
		t.Fatalf("the new process ended before it promoted the node cache: %s", to.dump())
	} else {
		reportPromotion(t, to.name, r.hops.Add(1), line)
	}
	handle.mustRead(t)
	mustf(t, r.whoami(), "a new connection after the hop")
	r.readable(t)
	handle.mustRead(t)
	if p != nil && (p.ops.Load() == before || p.fails.Load() != 0) {
		t.Fatalf("the prober made %d requests during the hop (before: %d) and %d failed twice, the first: %s", p.ops.Load()-before, before, p.fails.Load(), p.firstError())
	}
	return to, tl.Listener
}

const promotionLogEnv = "MOTTE_TEST_PROMOTION_LOG"

var promotionMu sync.Mutex

// reportPromotion appends the promotion row of a hop to the file that promotionLogEnv names, which the workflow prints
// after the run: go test -json holds back the output of a passing test, and its standard error.
func reportPromotion(t *testing.T, name string, hop int64, line string) {
	t.Helper()
	t.Logf("the node cache promotion of %s: %s", name, line)
	path := os.Getenv(promotionLogEnv)
	if path == "" {
		return
	}
	var l struct {
		Outcome string `json:"outcome"`
		WaitMS  int64  `json:"wait_ms"`
	}
	mustf(t, json.Unmarshal([]byte(line), &l), "the promotion line %q", line)
	promotionMu.Lock()
	defer promotionMu.Unlock()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0o644)
	mustf(t, err, "open %s", path)
	defer f.Close()
	row := fmt.Sprintf("%s: hop %d: the node cache promotion of %s: outcome=%s wait_ms=%d\n", t.Name(), hop, name, l.Outcome, l.WaitMS)
	_, err = f.WriteString(row)
	mustf(t, err, "write %s", path)
	all, err := os.ReadFile(path)
	mustf(t, err, "read %s", path)
	if !strings.Contains(string(all), row) {
		t.Fatalf("the row of hop %d is not in %s: %s", hop, path, all)
	}
}

// wantInode checks the control socket after a hop against what the new process reported: with the passed listener the
// inode stays, and without it the staged socket replaces it.
func (r *takeoverRig) wantInode(t *testing.T, was uint64, passed bool) uint64 {
	t.Helper()
	got := r.inode(t)
	if passed != (got == was) {
		t.Fatalf("the new process passed the control listener: %v, and the inode of the control socket went from %d to %d", passed, was, got)
	}
	return got
}

func TestTwoDaemonsOfTheSameBuildHandTheControlListenerOnWithoutAGap(t *testing.T) {
	t.Parallel()
	r := newTakeoverRig(t)
	bin := newVFSD(t)
	first := r.start(t, "the first daemon", bin, false)
	first.mustLog(t, "mounted")
	r.readable(t)
	ino := r.inode(t)
	bound, err := r.instance()
	mustf(t, err, "the first daemon")
	if !regexp.MustCompile(`^[0-9a-f]{32}$`).MatchString(bound) {
		t.Fatalf("the first daemon named the instance %q, want 32 lowercase hex digits", bound)
	}
	p := r.probe(t)
	second, passed := r.takeOver(t, first, bin, p)
	if !passed {
		t.Fatal("a daemon of the same build did not pass the control listener")
	}
	ino = r.wantInode(t, ino, passed)
	if got, err := r.instance(); err != nil || got != bound {
		t.Fatalf("whoami after the takeover named %q, want %q (%v)", got, bound, err)
	}
	_, passed = r.takeOver(t, second, bin, p)
	if !passed {
		t.Fatal("the second hop of the same build did not pass the control listener")
	}
	if got, err := r.instance(); err != nil || got != bound {
		t.Fatalf("whoami after the second takeover named %q, want %q (%v)", got, bound, err)
	}
	p.stop()
	if got := r.wantInode(t, ino, passed); p.fails.Load() != 0 {
		t.Fatalf("after two takeovers the control socket has inode %d (was %d) and %d requests failed twice, the first: %s", got, ino, p.fails.Load(), p.firstError())
	}
}

func TestADaemonOfTheNewBuildTakesOverFromThePreviousReleaseAndTheNextTakeoverPassesTheListener(t *testing.T) {
	t.Parallel()
	r := newTakeoverRig(t)
	prev := binary(t, "MOTTE_TEST_VFSD", "")
	bin := newVFSD(t)
	old := r.start(t, "the previous release", prev, false)
	old.mustLog(t, "mounted")
	r.readable(t)
	oldIno := r.inode(t)
	second, passed := r.takeOver(t, old, bin, nil)
	ino := r.wantInode(t, oldIno, passed)
	p := r.probe(t)
	_, passed = r.takeOver(t, second, bin, p)
	if !passed {
		t.Fatal("a daemon of the new build did not pass the control listener to the next one")
	}
	p.stop()
	if got := r.wantInode(t, ino, passed); p.fails.Load() != 0 {
		t.Fatalf("after the takeover from the new build the control socket has inode %d (was %d) and %d requests failed twice, the first: %s", got, ino, p.fails.Load(), p.firstError())
	}
}

func TestADaemonWithARelativeControlPathKeepsItsListenerAndTheTakeoverStillReplacesTheSocket(t *testing.T) {
	t.Parallel()
	r := newTakeoverRig(t)
	r.ctlArg = filepath.Join("ctl", "s")
	bin := newVFSD(t)
	first := r.start(t, "the first daemon", bin, false)
	first.mustLog(t, "mounted")
	r.readable(t)
	ino := r.inode(t)
	_, passed := r.takeOver(t, first, bin, nil)
	if passed {
		t.Fatal("a daemon with a relative control path passed its listener")
	}
	if got := r.wantInode(t, ino, passed); got == ino {
		t.Fatalf("the inode of the control socket stayed %d", got)
	}
}

var mountinfoPath = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

func (r *takeoverRig) mounted(t *testing.T) bool {
	t.Helper()
	parent, err := filepath.EvalSymlinks(filepath.Dir(r.mnt))
	mustf(t, err, "resolve %s", r.mnt)
	real := filepath.Join(parent, filepath.Base(r.mnt))
	info, err := os.ReadFile("/proc/self/mountinfo")
	mustf(t, err, "read mountinfo")
	for _, line := range strings.Split(string(info), "\n") {
		if f := strings.Fields(line); len(f) > 4 && mountinfoPath.Replace(f[4]) == real {
			return true
		}
	}
	return false
}

func (r *takeoverRig) readableWithin(t *testing.T, within time.Duration) {
	t.Helper()
	type result struct {
		b   []byte
		err error
	}
	done := make(chan result, 1)
	go func() {
		b, err := os.ReadFile(filepath.Join(r.mnt, "README"))
		done <- result{b, err}
	}()
	select {
	case res := <-done:
		if res.err != nil || string(res.b) != "hello" {
			t.Errorf("the mount reads %q, %v, want hello", res.b, res.err)
		}
	case <-time.After(within): //lint:allow wallclock a hung mount answers no read and has no event
		t.Fatalf("a read of the mount did not end within %s", within)
	}
}

func TestAFreshIntreeStartMountsServesAndLeavesNothingBehindAfterSIGTERM(t *testing.T) {
	t.Parallel()
	r := newTakeoverRig(t)
	d := r.start(t, "the daemon", newVFSD(t), false)
	if line := d.mustLog(t, "mounted"); !strings.Contains(line, `"server":"intree"`) {
		t.Fatalf("the daemon did not serve with the in-tree server: %s", line)
	}
	r.readableWithin(t, 30*time.Second)
	mustf(t, r.whoami(), "the control socket of a fresh start")
	if !r.mounted(t) {
		t.Fatalf("mountinfo lists no mount at %s while the daemon serves it", r.mnt)
	}
	mustf(t, d.cmd.Process.Signal(syscall.SIGTERM), "SIGTERM")
	d.mustEnd(t)
	if code := d.cmd.ProcessState.ExitCode(); code != 0 {
		t.Fatalf("the daemon exited with %d after SIGTERM: %s", code, d.dump())
	}
	if r.mounted(t) {
		t.Fatalf("the mount at %s is still there after the daemon ended", r.mnt)
	}
	ctlDir := filepath.Dir(r.ctl)
	entries, err := os.ReadDir(ctlDir)
	mustf(t, err, "read the control directory")
	var got []string
	for _, e := range entries {
		got = append(got, e.Name())
	}
	want := []string{".stage.lock", "handoff.sock", "nodes.log", filepath.Base(r.ctl)}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("the control directory holds %v, want exactly %v: the permanent guard of the directory, the control socket, the handoff socket and the node log, and no stage name", got, want)
	}
	beside, err := os.ReadDir(r.dir)
	mustf(t, err, "read the directory of the cache")
	for _, e := range beside {
		if strings.HasPrefix(e.Name(), "cache-follower-") {
			t.Fatalf("a fresh start left the private directory %s beside the cache", e.Name())
		}
	}
}

func remountReadOnly(t *testing.T, dir string) {
	t.Helper()
	mustf(t, syscall.Mount(dir, dir, "", syscall.MS_BIND, ""), "bind %s", dir)
	t.Cleanup(func() { _ = syscall.Unmount(dir, syscall.MNT_DETACH) })
	mustf(t, syscall.Mount("", dir, "", syscall.MS_REMOUNT|syscall.MS_BIND|syscall.MS_RDONLY, ""), "remount %s read-only", dir)
}

func TestATakeoverThatFailsBeforeReadyLeavesTheOldDaemonServingAndTheNextTakeoverWorks(t *testing.T) {
	t.Parallel()
	r := newTakeoverRig(t)
	bin := newVFSD(t)
	first := r.start(t, "the first daemon", bin, false)
	first.mustLog(t, "mounted")
	r.readable(t)
	handle := r.hold(t)
	defer handle.f.Close()
	ino := r.inode(t)
	dir := filepath.Dir(r.ctl)
	remountReadOnly(t, dir)
	failed := r.start(t, "the failing daemon", bin, true)
	failed.mustEnd(t)
	if code := failed.cmd.ProcessState.ExitCode(); code == 0 {
		t.Fatalf("a takeover that cannot stage its handoff socket exited with 0: %s", failed.dump())
	}
	if _, took := failed.waitLine(t, "took over the mount", time.Second); took {
		t.Fatalf("the failing daemon took the mount over: %s", failed.dump())
	}
	if _, ok := first.waitMatch(t, "takeover failed at ready:", 60*time.Second); !ok {
		t.Fatalf("the old daemon did not log a takeover that failed at ready: %s", first.dump())
	}
	if !strings.Contains(failed.dump(), "read-only file system") {
		t.Fatalf("the new daemon did not fail on the read-only directory: %s", failed.dump())
	}
	select {
	case <-first.exited:
		t.Fatalf("the old daemon ended after a takeover that failed before READY: %s", first.dump())
	default:
	}
	mustf(t, r.whoami(), "the old daemon after the rollback")
	r.readableWithin(t, 30*time.Second)
	handle.mustRead(t)
	mustf(t, syscall.Unmount(dir, syscall.MNT_DETACH), "unmount the read-only directory")
	if got := r.inode(t); got != ino {
		t.Fatalf("the control socket changed from inode %d to %d after the rollback", ino, got)
	}
	r.takeOver(t, first, bin, nil)
}

func leftBehind(t *testing.T, dir, name, network string) {
	t.Helper()
	ln, err := net.ListenUnix(network, &net.UnixAddr{Name: filepath.Join(dir, name), Net: network})
	mustf(t, err, "bind %s", name)
	ln.SetUnlinkOnClose(false)
	mustf(t, ln.Close(), "close %s", name)
}

func stageNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	mustf(t, err, "read %s", dir)
	var names []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), ".c.") || strings.HasPrefix(e.Name(), ".h.") {
			names = append(names, e.Name())
		}
	}
	return names
}

const (
	deadControl = ".c.00000000000000aa"
	deadHandoff = ".h.00000000000000bb"
	deadLater   = ".h.00000000000000cc"
	liveHandoff = ".h.00000000000000dd"
)

func TestTheNamesOfAnAttemptThatEndedAreSweptByTheNextFreshStartAndTheNextTakeoverAndALiveStageIsKept(t *testing.T) {
	t.Parallel()
	r := newTakeoverRig(t)
	bin := newVFSD(t)
	dir := filepath.Dir(r.ctl)
	leftBehind(t, dir, deadControl, "unix")
	leftBehind(t, dir, deadHandoff, "unixpacket")
	live, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: filepath.Join(dir, liveHandoff), Net: "unixpacket"})
	mustf(t, err, "bind the live stage")
	live.SetUnlinkOnClose(false)
	t.Cleanup(func() { _ = live.Close() })
	first := r.start(t, "the first daemon", bin, false)
	first.mustLog(t, "mounted")
	if got := stageNames(t, dir); len(got) != 1 || got[0] != liveHandoff {
		t.Fatalf("after a fresh start the stage names are %v, want only the live %s", got, liveHandoff)
	}
	leftBehind(t, dir, deadLater, "unixpacket")
	second := r.start(t, "the second daemon", bin, true)
	second.mustLog(t, "swept the staging sockets of attempts that ended")
	first.mustEnd(t)
	if got := stageNames(t, dir); len(got) != 1 || got[0] != liveHandoff {
		t.Fatalf("after a takeover the stage names are %v, want only the live %s", got, liveHandoff)
	}
}

func TestAFreshStartBesideAnAdoptingDaemonInASharedDirectoryKeepsItsStageAndItsSockets(t *testing.T) {
	t.Parallel()
	r := newTakeoverRig(t)
	bin := newVFSD(t)
	dir := filepath.Dir(r.ctl)
	first := r.start(t, "the first daemon", bin, false)
	first.mustLog(t, "mounted")
	r.readable(t)
	other := r.sibling(t)
	other.ctl = filepath.Join(dir, "other")
	other.ctlArg = other.ctl
	other.handoffArg = filepath.Join(dir, "other-handoff.sock")
	other.nodeLogArg = filepath.Join(dir, "other-nodes.log")
	live, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: filepath.Join(dir, liveHandoff), Net: "unixpacket"})
	mustf(t, err, "bind the stage of an adopting attempt")
	live.SetUnlinkOnClose(false)
	t.Cleanup(func() { _ = live.Close() })
	leftBehind(t, dir, deadHandoff, "unixpacket")
	fresh := other.start(t, "the fresh daemon beside it", bin, false)
	fresh.mustLog(t, "mounted")
	freshInstance, err := other.instance()
	mustf(t, err, "the fresh daemon")
	firstInstance, err := r.instance()
	mustf(t, err, "the first daemon beside the fresh start")
	if freshInstance == "" || firstInstance == "" || freshInstance == firstInstance {
		t.Fatalf("the two sockets answer with the instances %q and %q, want one daemon each", firstInstance, freshInstance)
	}
	r.readable(t)
	if got := stageNames(t, dir); len(got) != 1 || got[0] != liveHandoff {
		t.Fatalf("after a fresh start beside an adopting daemon the stage names are %v, want only the live %s", got, liveHandoff)
	}
	r.takeOver(t, first, bin, nil)
}

var (
	builtMu  sync.Mutex
	builtBin string
	builtDir string
	hookBin  string
	hookDir  string
)

// newHookVFSD builds motte-vfsd with the tag e2ehook once, which lets a test hold the old plugin at a step of the takeover. The
// release and the CI builds do not set the tag.
func newHookVFSD(t *testing.T) string {
	t.Helper()
	builtMu.Lock()
	defer builtMu.Unlock()
	if hookBin != "" {
		return hookBin
	}
	dir, err := os.MkdirTemp("", "vfsd-hook-build")
	mustf(t, err, "build dir")
	hookDir = dir
	out := filepath.Join(dir, "motte-vfsd")
	if b, err := testcount.Command(t, "go", "build", "-tags", "e2ehook", "-o", out, "go.majorcontext.com/motte/cmd/motte-vfsd").CombinedOutput(); err != nil {
		t.Fatalf("build motte-vfsd with the hook: %v\n%s", err, b)
	}
	hookBin = out
	return out
}

// newVFSD builds the motte-vfsd of the commit once for the tests of the package, in a directory that TestMain removes.
func newVFSD(t *testing.T) string {
	t.Helper()
	builtMu.Lock()
	defer builtMu.Unlock()
	if builtBin != "" {
		return builtBin
	}
	if path := os.Getenv("MOTTE_TEST_VFSD_NEW"); path != "" {
		builtBin = binary(t, "MOTTE_TEST_VFSD_NEW", "")
		return builtBin
	}
	dir, err := os.MkdirTemp("", "vfsd-build")
	mustf(t, err, "build dir")
	builtDir = dir
	out := filepath.Join(dir, "motte-vfsd")
	if b, err := testcount.Command(t, "go", "build", "-o", out, "go.majorcontext.com/motte/cmd/motte-vfsd").CombinedOutput(); err != nil {
		t.Fatalf("build motte-vfsd: %v\n%s", err, b)
	}
	builtBin = out
	return out
}
