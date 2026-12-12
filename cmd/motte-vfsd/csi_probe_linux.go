//go:build linux

package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/store"
)

func init() {
	platformCommands["csi-ready"] = runCSIReady
	platformCommands["csi-live"] = runCSILive
}

const readyDialBound = 3 * time.Second

// runCSIReady is the readiness probe of the plugin pod. It passes only when the process that answers at the handoff
// socket runs in this container and holds the exclusive lock of the node cache, which is the promotion. The old pod
// fails it once its successor owns the name, because that peer is in another container; that is expected.
func runCSIReady(ctx context.Context, args []string) error {
	fl := flag.NewFlagSet("csi-ready", flag.ExitOnError)
	handoff := fl.String("handoff-socket", "", "handoff socket of the plugin")
	state := fl.String("state", "", "state directory of the plugin")
	_ = fl.Parse(args)
	if *handoff == "" || *state == "" {
		return errors.New("-handoff-socket and -state are required")
	}
	return csiReady(ctx, *handoff, filepath.Join(*state, "cache"), "/proc")
}

func csiReady(ctx context.Context, handoff, cacheDir, proc string) error {
	pid, pidfd, err := dialPeer(ctx, handoff)
	if err != nil {
		return err
	}
	closeFD := func() {
		if pidfd >= 0 {
			_ = unix.Close(pidfd)
		}
	}
	mine, err := os.ReadFile(filepath.Join(proc, "self", "cgroup"))
	if err != nil {
		closeFD()
		return err
	}
	theirs, err := os.ReadFile(filepath.Join(proc, strconv.Itoa(pid), "cgroup"))
	if err != nil || !bytes.Equal(mine, theirs) {
		closeFD()
		return fmt.Errorf("the process %d that answers at the handoff socket is not in this container", pid)
	}
	proof := store.ProveOwnerOf(cacheDir, pid, pidfd)
	if proof == nil {
		return fmt.Errorf("the process %d of this container does not hold the node cache: not promoted", pid)
	}
	proof.Close()
	return nil
}

func dialPeer(ctx context.Context, path string) (int, int, error) {
	ctx, cancel := context.WithTimeout(ctx, readyDialBound)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unixpacket", path)
	if err != nil {
		return 0, -1, fmt.Errorf("no takeover server answers at the handoff socket: %w", err)
	}
	defer conn.Close()
	raw, err := conn.(*net.UnixConn).SyscallConn()
	if err != nil {
		return 0, -1, err
	}
	var cred *unix.Ucred
	pidfd := -1
	var cerr error
	if err := raw.Control(func(fd uintptr) {
		cred, cerr = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		if cerr != nil {
			return
		}
		if v, gerr := unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_PEERPIDFD); gerr == nil {
			pidfd = v
		}
	}); err != nil {
		return 0, -1, err
	}
	if cerr != nil {
		return 0, -1, cerr
	}
	return int(cred.Pid), pidfd, nil
}

// runCSILive is the liveness probe. A liveness kill ends every mount of the node, so it fails only for the one state
// that no plugin recovers from by itself: the plugin process of this container is stopped. A plugin that waits for the
// old plugin, serves no handoff name or is slow passes.
func runCSILive(context.Context, []string) error {
	return csiLive("/proc")
}

func csiLive(proc string) error {
	mine, err := os.ReadFile(filepath.Join(proc, "self", "cgroup"))
	if err != nil {
		return nil
	}
	self := strconv.Itoa(os.Getpid())
	ents, err := os.ReadDir(proc)
	if err != nil {
		return nil
	}
	for _, e := range ents {
		pid := e.Name()
		if pid == self || pid == "" || pid[0] < '0' || pid[0] > '9' {
			continue
		}
		dir := filepath.Join(proc, pid)
		if cg, err := os.ReadFile(filepath.Join(dir, "cgroup")); err != nil || !bytes.Equal(cg, mine) {
			continue
		}
		cmd, err := os.ReadFile(filepath.Join(dir, "cmdline"))
		if err != nil {
			continue
		}
		args := bytes.Split(bytes.TrimRight(cmd, "\x00"), []byte{0})
		if len(args) < 2 || string(args[1]) != "csi" {
			continue
		}
		stat, err := os.ReadFile(filepath.Join(dir, "stat"))
		if err != nil {
			continue
		}
		if i := bytes.LastIndexByte(stat, ')'); i >= 0 && i+2 < len(stat) && (stat[i+2] == 'T' || stat[i+2] == 't') {
			return fmt.Errorf("the plugin process %s is stopped", pid)
		}
	}
	return nil
}
