//go:build linux && (amd64 || arm64)

package lower

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/nodeid"
	"go.majorcontext.com/tools/testcount"
)

const helperRole = "MOTTE_TEST_TAKEOVER_ROLE"

func helperEnv(key string) string { return os.Getenv("MOTTE_TEST_TAKEOVER_" + key) }

func say(format string, args ...any) { fmt.Printf("@@ "+format+"\n", args...) }

func helperVFS(t *testing.T, nodeLog string) *VFS {
	rt := newRawTree(t)
	v, err := New(t.Context(), Config{Store: rt.cache.Store, Cache: rt.cache, Tree: rt.root, TreeTime: time.Unix(1, 0), UID: 7, GID: 8, NodeLog: nodeLog})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// TestTakeoverHelper is not a test: the kernel tests start the test binary with it as the old or the new process of a
// takeover, and it ends with the process.
func TestTakeoverHelper(t *testing.T) {
	role, dir := os.Getenv(helperRole), helperEnv("DIR")
	switch role {
	case "old":
		v := helperVFS(t, filepath.Join(dir, "nodes.log"))
		m, err := v.MountIntree(t.Context(), filepath.Join(dir, "mnt"), MountOpts{})
		if err != nil {
			t.Fatal(err)
		}
		ln, err := listenTakeover(filepath.Join(dir, "handoff.sock"))
		if err != nil {
			t.Fatal(err)
		}
		ln.SetUnlinkOnClose(false)
		srv := &TakeoverServer{Hello: NewHello(), Log: v.NodeLogFile(), Deadline: 2 * time.Second, Export: func(ctx context.Context) (Handoff, error) { return m.Export(ctx) }}
		said := make(chan struct{})
		go func() {
			_ = srv.Serve(t.Context(), ln)
			say("HANDEDOFF")
			close(said)
		}()
		say("READY")
		if err := m.Wait(); err != nil {
			t.Fatal(err)
		}
		<-said
	case "new":
		v := helperVFS(t, "")
		cmds := bufio.NewScanner(os.Stdin)
		cmds.Scan()
		pre, _ := PreReplayLog(filepath.Join(dir, "nodes.log"))
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		if helperEnv("DIE_AT_GO") != "" {
			ctx = context.WithValue(ctx, goHook{}, func() { os.Exit(7) })
		}
		var m *Intree
		taken, err := RequestTakeover(ctx, filepath.Join(dir, "handoff.sock"), NewHello(), func(dev, log *os.File, state []byte) (Adopted, error) {
			var aerr error
			m, aerr = v.AdoptIntreeHeld(ctx, filepath.Join(dir, "mnt"), MountOpts{}, dev, log, state, pre)
			return m, aerr
		})
		if err != nil || !taken {
			t.Fatalf("RequestTakeover = %v, %v", taken, err)
		}
		say("SERVING")
		cmds.Scan()
		if err := m.Unmount(); err != nil {
			t.Fatal(err)
		}
	}
}

type helper struct {
	stdin  io.WriteCloser
	lines  chan string
	done   chan struct{}
	status error
}

func startHelper(t *testing.T, dir, role string, env ...string) *helper {
	t.Helper()
	cmd := testcount.Command(t, os.Args[0], "-test.run=^TestTakeoverHelper$", "-test.count=1")
	cmd.Env = append(append(os.Environ(), helperRole+"="+role, "MOTTE_TEST_TAKEOVER_DIR="+dir), env...)
	cmd.Stderr = os.Stderr
	in, _ := cmd.StdinPipe()
	out, _ := cmd.StdoutPipe()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	h := &helper{stdin: in, lines: make(chan string, 16), done: make(chan struct{})}
	go func() {
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			if rest, ok := strings.CutPrefix(sc.Text(), "@@ "); ok {
				t.Logf("%s: %s", role, rest)
				h.lines <- rest
			} else {
				fmt.Fprintln(os.Stderr, sc.Text())
			}
		}
		close(h.lines)
		h.status = cmd.Wait()
		close(h.done)
	}()
	t.Cleanup(func() { _ = cmd.Process.Kill(); <-h.done })
	return h
}

func (h *helper) expect(t *testing.T, want string) {
	t.Helper()
	select {
	case line := <-h.lines:
		if line != want {
			t.Fatalf("the helper said %q, want %q", line, want)
		}
	case <-time.After(90 * time.Second): //lint:allow wallclock a hung mount has no event to wait for
		t.Fatalf("timed out waiting for %q", want)
	}
}

func kernelRig(t *testing.T, newEnv ...string) (string, *helper, func(), func() string, *helper) {
	t.Helper()
	if os.Geteuid() != 0 {
		skipOrFail(t, "the test needs root")
	}
	dir, err := os.MkdirTemp("", "mtk")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	mnt := filepath.Join(dir, "mnt")
	if err := os.Mkdir(mnt, 0o755); err != nil {
		t.Fatal(err)
	}
	old := startHelper(t, dir, "old")
	old.expect(t, "READY")
	t.Cleanup(func() { _ = syscall.Unmount(mnt, syscall.MNT_DETACH) })
	watchdog(t, mnt)
	nw := startHelper(t, dir, "new", newEnv...)
	mark, result := startReader(t, mnt)
	return dir, old, mark, result, nw
}

func startReader(t *testing.T, mnt string) (func(), func() string) {
	t.Helper()
	fd, err := unix.Open(mnt+"/README", unix.O_RDONLY, 0)
	var st unix.Stat_t
	if err == nil {
		err = unix.Fstat(fd, &st)
	}
	if err != nil {
		t.Fatalf("the reader cannot start: %v", err)
	}
	stop, marked, done := make(chan struct{}), make(chan struct{}), make(chan string, 1)
	go func() {
		var errs, ops int
		var first string
		var worst time.Duration
		after := false
		fail := func(format string, args ...any) {
			if errs++; first == "" {
				first = fmt.Sprintf(format, args...)
			}
		}
		buf := make([]byte, 5)
		for {
			select {
			case <-stop:
				_ = unix.Close(fd)
				done <- fmt.Sprintf("errors=%d first=%q during=%s ops=%d", errs, first, worst, ops)
				return
			case <-marked:
				after = true
			default:
			}
			ops++
			t0 := time.Now()
			if n, err := unix.Pread(fd, buf, 0); err != nil || n != 5 || string(buf) != "hello" {
				fail("pread: %d %v", n, err)
			}
			var s unix.Stat_t
			if err := unix.Fstat(fd, &s); err != nil || s.Ino != st.Ino {
				fail("fstat: ino %d, want %d, %v", s.Ino, st.Ino, err)
			}
			if after {
				worst = max(worst, time.Since(t0))
			}
		}
	}()
	return func() { close(marked) }, func() string {
		close(stop)
		res := <-done
		if !strings.Contains(res, "errors=0 ") {
			t.Fatalf("the reader saw errors: %s", res)
		}
		return res
	}
}

func serves(t *testing.T, dir string) {
	t.Helper()
	for _, name := range []string{"README", "many/f150"} {
		if _, err := readRaw(filepath.Join(dir, "mnt", name)); err != nil {
			t.Fatalf("a read of %s: %v", name, err)
		}
	}
}

func probeNodeLog(path string) error {
	l, err := nodeid.CreateFileLog(path, nodeid.Header{})
	if err != nil {
		return err
	}
	return l.Close()
}

func TestAKernelTakeoverMovesTheMountWithoutAnErrorForTheReader(t *testing.T) {
	dir, old, mark, result, nw := kernelRig(t)
	mark()
	io.WriteString(nw.stdin, "GO\n")
	nw.expect(t, "SERVING")
	old.expect(t, "HANDEDOFF")
	t.Logf("gap: %s", result())
	<-old.done
	if old.status != nil {
		t.Fatalf("the old process: %v", old.status)
	}
	serves(t, dir)
	logPath := filepath.Join(dir, "nodes.log")
	if err := probeNodeLog(logPath); !errors.Is(err, nodeid.ErrLogHeld) {
		t.Fatalf("the node log after the takeover: %v, want it held by the new process", err)
	}
	io.WriteString(nw.stdin, "QUIT\n")
	<-nw.done
	if nw.status != nil {
		t.Fatalf("the new process: %v", nw.status)
	}
	if err := probeNodeLog(logPath); err != nil {
		t.Fatalf("the node log after both processes ended: %v, want it free", err)
	}
}

func TestAKernelTakeoverThatTheNewProcessEndsBeforeSERVINGLeavesTheOldOneServing(t *testing.T) {
	dir, old, _, result, nw := kernelRig(t, "MOTTE_TEST_TAKEOVER_DIE_AT_GO=1")
	io.WriteString(nw.stdin, "GO\n")
	<-nw.done
	var exit *exec.ExitError
	if !errors.As(nw.status, &exit) || exit.ExitCode() != 7 {
		t.Fatalf("the new process: %v, want exit status 7", nw.status)
	}
	result()
	select {
	case <-old.done:
		t.Fatal("the old process ended")
	default:
	}
	serves(t, dir)
}
