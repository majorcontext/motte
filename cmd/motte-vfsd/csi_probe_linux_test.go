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
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return proc
}

func TestNotReadyWhileTheNameIsNotAnsweredOrTheCacheIsNotHeld(t *testing.T) {
	t.Parallel()
	dir := shortDir(t)
	handoff, cacheDir := filepath.Join(dir, "h.sock"), filepath.Join(dir, "cache")
	idleGroup(t, handoff)
	if err := csiReady(t.Context(), handoff, cacheDir, "/proc"); err == nil || !strings.Contains(err.Error(), "not promoted") {
		t.Fatalf("a peer at the name that holds no cache passed or failed for another reason: %v", err)
	}
	if err := csiReady(t.Context(), filepath.Join(dir, "none.sock"), cacheDir, "/proc"); err == nil {
		t.Fatal("a missing name is ready")
	}
	pid := strconv.Itoa(os.Getpid())
	other := fakeProc(t, map[string]string{"self/cgroup": "0::/a\n", pid + "/cgroup": "0::/b\n"})
	if err := csiReady(t.Context(), handoff, cacheDir, other); err == nil || !strings.Contains(err.Error(), "not in this container") {
		t.Fatalf("the old pod stays ready after its successor owns the name: %v", err)
	}
}

func TestReadyWhenThePeerOfTheNameInThisContainerHoldsTheNodeCache(t *testing.T) {
	t.Parallel()
	dir := shortDir(t)
	handoff, cacheDir := filepath.Join(dir, "h.sock"), filepath.Join(dir, "cache")
	idleGroup(t, handoff)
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
	if err := csiReady(t.Context(), handoff, cacheDir, "/proc"); err != nil {
		t.Fatalf("the promoted plugin of this container is not ready: %v", err)
	}
}

func TestAProbeThatConnectsAndClosesNeverDisturbsATakeoverInProgress(t *testing.T) {
	t.Parallel()
	dir := shortDir(t)
	handoff, cacheDir := filepath.Join(dir, "h.sock"), filepath.Join(dir, "cache")
	entered := make(chan int, 2)
	gate := make(chan struct{})
	var calls atomic.Int32
	logged := make(chan string, 8)
	serveGroup(t, &lower.GroupServer{Hello: lower.NewGroupHello(), Export: func(context.Context, bool) (lower.GroupExport, error) {
		n := int(calls.Add(1))
		entered <- n
		if n == 1 {
			<-gate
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
	_ = csiReady(t.Context(), handoff, cacheDir, "/proc")
	close(gate)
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

func TestLivenessFailsOnlyForAStoppedPluginOfThisContainer(t *testing.T) {
	t.Parallel()
	const mine = "0::/a\n"
	plugin := func(state, cgroup string) map[string]string {
		return map[string]string{
			"self/cgroup": mine, "100/cgroup": cgroup, "100/cmdline": "/usr/local/bin/motte-vfsd\x00csi\x00--state=/s\x00",
			"100/stat": "100 (motte-vfsd) " + state + " 1 1 1\n",
		}
	}
	for _, c := range []struct {
		name  string
		files map[string]string
		fail  bool
	}{
		{"running", plugin("S", mine), false},
		{"stopped", plugin("T", mine), true},
		{"traced stop", plugin("t", mine), true},
		{"stopped plugin of another container", plugin("T", "0::/b\n"), false},
		{"no plugin", map[string]string{"self/cgroup": mine}, false},
	} {
		if err := csiLive(fakeProc(t, c.files)); (err != nil) != c.fail {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}
