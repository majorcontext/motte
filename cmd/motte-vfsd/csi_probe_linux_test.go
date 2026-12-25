//go:build linux && (amd64 || arm64)

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"go.majorcontext.com/motte/internal/vfs/lower"
	"go.majorcontext.com/motte/internal/vfs/store"
)

func idleGroup(t *testing.T, path string) {
	t.Helper()
	serveGroup(t, &lower.GroupServer{Hello: lower.NewGroupHello(), Export: func(context.Context, bool) (lower.GroupExport, error) {
		return nil, errors.New("not exported")
	}}, path)
}

func fakeProc(t *testing.T, files map[string]string) string {
	t.Helper()
	proc := t.TempDir()
	for name, body := range files {
		p := filepath.Join(proc, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		var err error
		if strings.HasSuffix(name, "/exe") && body == "\x00unreadable" {
			err = os.WriteFile(p, nil, 0o644)
		} else if strings.HasSuffix(name, "/exe") {
			err = os.Symlink(body, p)
		} else {
			err = os.WriteFile(p, []byte(body), 0o644)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return proc
}

func readyFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "ready")
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestNotReadyBeforeTheReadyPointOrInAnotherContainerOrWithoutTheNodeCache(t *testing.T) {
	t.Parallel()
	cacheDir, pid := filepath.Join(t.TempDir(), "cache"), strconv.Itoa(os.Getpid())
	other := fakeProc(t, map[string]string{"self/cgroup": "0::/a\n", pid + "/cgroup": "0::/b\n"})
	unreadable := fakeProc(t, map[string]string{"self/cgroup": "0::/a\n"})
	for name, c := range map[string]struct {
		file, proc, want string
	}{
		"no file":              {filepath.Join(t.TempDir(), "absent"), "/proc", "ready point"},
		"an empty file":        {readyFile(t, ""), "/proc", "no process id"},
		"a garbled file":       {readyFile(t, "ready now"), "/proc", "no process id"},
		"a process that ended": {readyFile(t, "4194304 standby"), "/proc", "is gone"},
		"another container":    {readyFile(t, pid+" standby"), other, "not in this container"},
		"an unreadable cgroup": {readyFile(t, pid+" standby"), unreadable, "compare the cgroups"},
		"no node cache":        {readyFile(t, pid+" serving"), "/proc", "not promoted"},
	} {
		if err := csiReady(cacheDir, c.file, c.proc); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", name, err, c.want)
		}
	}
}

func TestReadyWhenThePluginOfThisContainerStandsByOrHoldsTheNodeCache(t *testing.T) {
	t.Parallel()
	cacheDir, pid := filepath.Join(t.TempDir(), "cache"), strconv.Itoa(os.Getpid())
	if err := csiReady(cacheDir, readyFile(t, pid+" standby"), "/proc"); err != nil {
		t.Fatalf("a standby is not ready: %v", err)
	}
	release, err := store.HoldNodeCache(cacheDir)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if p := store.ProveOwnerOf(cacheDir, os.Getpid(), -1); p == nil {
		t.Skip("this kernel gives no proof of a lock holder")
	} else {
		p.Close()
	}
	if err := csiReady(cacheDir, readyFile(t, pid+" serving"), "/proc"); err != nil {
		t.Fatalf("the plugin that serves is not ready: %v", err)
	}
}

func TestAProbeThatGetsNoAnswerNeverDisturbsATakeoverInProgress(t *testing.T) {
	t.Parallel()
	dir := shortDir(t)
	handoff := filepath.Join(dir, "h.sock")
	entered := make(chan int, 2)
	gate := make(chan struct{})
	var releaseGate sync.Once
	defer releaseGate.Do(func() { close(gate) })
	var calls atomic.Int32
	logged := make(chan string, 8)
	serveGroup(t, &lower.GroupServer{Hello: lower.NewGroupHello(), Export: func(ctx context.Context, _ bool) (lower.GroupExport, error) {
		n := int(calls.Add(1))
		entered <- n
		if n == 1 {
			select {
			case <-gate:
			case <-ctx.Done():
			}
		}
		return nil, errors.New("not exported")
	}, Logf: func(f string, _ ...any) { logged <- f }}, handoff)
	hello, _ := json.Marshal(lower.NewGroupHello())
	begin := func() *net.UnixConn {
		c, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: handoff, Net: "unixpacket"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		if _, err := c.Write(hello); err != nil {
			t.Fatal(err)
		}
		return c
	}
	first := begin()
	if n := <-entered; n != 1 {
		t.Fatalf("call %d", n)
	}
	if h := (&csiHandoff{sock: handoff}); h.answers() {
		t.Fatal("a probe was answered in the middle of a takeover")
	}
	releaseGate.Do(func() { close(gate) })
	buf := make([]byte, 64)
	if n, err := first.Read(buf); err != nil || !strings.HasPrefix(string(buf[:n]), "ERR") {
		t.Fatalf("the conversation in progress ended with %q, %v", buf[:n], err)
	}
	begin()
	if n := <-entered; n != 2 {
		t.Fatalf("the takeover after the probe is call %d", n)
	}
	for {
		select {
		case f := <-logged:
			if strings.Contains(f, "no hello") {
				t.Fatalf("the probe made the server log %q", f)
			}
			continue
		default:
		}
		break
	}
}

func TestLivenessFailsOnlyForTheOneStoppedPluginOfThisContainerWithEveryThreadStopped(t *testing.T) {
	t.Parallel()
	const mine, bin = "0::/a\n", "/usr/local/bin/motte-vfsd"
	plugin := func(pid, exe, cgroup string, states ...string) map[string]string {
		m := map[string]string{
			pid + "/cgroup": cgroup, pid + "/exe": exe, pid + "/cmdline": bin + "\x00csi\x00--state=/s\x00",
		}
		for i, st := range states {
			m[pid+"/task/"+strconv.Itoa(1000+i)+"/stat"] = pid + " (motte-vfsd) " + st + " 1 1 1\n"
		}
		return m
	}
	merge := func(ms ...map[string]string) map[string]string {
		out := map[string]string{"self/cgroup": mine, "self/exe": bin}
		for _, m := range ms {
			for k, v := range m {
				out[k] = v
			}
		}
		return out
	}
	for _, c := range []struct {
		name  string
		files map[string]string
		fail  bool
	}{
		{"running", merge(plugin("100", bin, mine, "S", "S")), false},
		{"every thread stopped", merge(plugin("100", bin, mine, "T", "T", "T")), true},
		{"one thread still runs", merge(plugin("100", bin, mine, "T", "S")), false},
		{"a debugger stop of the leader", merge(plugin("100", bin, mine, "t", "T")), false},
		{"a debugger stop of a thread", merge(plugin("100", bin, mine, "T", "t")), false},
		{"another binary with the same argument", merge(plugin("100", "/usr/bin/gdb", mine, "T", "T")), false},
		{"another container", merge(plugin("100", bin, "0::/b\n", "T", "T")), false},
		{"two candidates", merge(plugin("100", bin, mine, "T"), plugin("101", bin, mine, "T")), false},
		{"a stopped helper beside a running plugin", merge(plugin("100", bin, mine, "S"), plugin("101", bin, mine, "T")), false},
		{"a stopped helper beside a plugin whose binary cannot be read", merge(plugin("100", "\x00unreadable", mine, "S"), plugin("101", bin, mine, "T")), false},
		{"no task list", merge(map[string]string{"100/cgroup": mine, "100/exe": bin, "100/cmdline": bin + "\x00csi\x00"}), false},
		{"no plugin", merge(), false},
	} {
		if err := csiLive(fakeProc(t, c.files)); (err != nil) != c.fail {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

func TestTheReadyFileHoldsThePidAndLeavesNoTemporaryFileEvenBesideADirectoryOfTheOldTempName(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "ready")
	if err := os.Mkdir(path+".tmp", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := writeReadyFile(path, roleServing); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != strconv.Itoa(os.Getpid())+" serving\n" {
		t.Fatalf("ready file %q, %v", got, err)
	}
	left, _ := os.ReadDir(dir)
	if len(left) != 2 {
		t.Fatalf("the write left %d entries, want the file and the directory", len(left))
	}
}
