//go:build linux

package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/store"
)

func init() {
	probeCommands["csi-ready"] = runCSIReady
	probeCommands["csi-live"] = runCSILive
}

const readyDialBound = 3 * time.Second

var errNotReady = errors.New("not ready")

// writeReadyFile records the process id of the plugin at its ready point. It lies in the file system of the container,
// which a new container starts with empty, so no state of an earlier plugin can pass for this one.
func writeReadyFile(path string) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".motte-vfsd-ready-*")
	if err != nil {
		return err
	}
	_, err = f.WriteString(strconv.Itoa(os.Getpid()))
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return err
}

// runCSIReady is the readiness probe of the plugin pod. It passes only when the process that answers at the handoff
// socket runs in this container, has written the ready file (its ready point: the node cache is owned and the owner
// steps ran to the end) and holds the exclusive lock of the node cache. The old pod fails it once its successor owns
// the name, because that peer is in another container; that is expected.
func runCSIReady(ctx context.Context, args []string) error {
	fl := flag.NewFlagSet("csi-ready", flag.ExitOnError)
	handoff := fl.String("handoff-socket", "", "handoff socket of the plugin")
	state := fl.String("state", "", "state directory of the plugin")
	ready := fl.String("ready-file", "", "file that the plugin writes at its ready point")
	_ = fl.Parse(args)
	if *handoff == "" || *state == "" || *ready == "" {
		return errors.New("-handoff-socket, -state and -ready-file are required")
	}
	return csiReady(ctx, *handoff, filepath.Join(*state, "cache"), *ready, "/proc")
}

func csiReady(ctx context.Context, handoff, cacheDir, readyFile, proc string) error {
	pid, pidfd, err := dialPeer(ctx, handoff)
	if err != nil {
		return err
	}
	if pidfd < 0 {
		fd, err := unix.PidfdOpen(pid, 0)
		if err != nil {
			return fmt.Errorf("%w: the peer %d is gone: %w", errNotReady, pid, err)
		}
		pidfd = fd
	}
	closeFD := func() { _ = unix.Close(pidfd) }
	mine, err := os.ReadFile(filepath.Join(proc, "self", "cgroup"))
	if err != nil {
		closeFD()
		return fmt.Errorf("read the cgroup of the probe: %w", err)
	}
	theirs, err := os.ReadFile(filepath.Join(proc, strconv.Itoa(pid), "cgroup"))
	if err != nil {
		closeFD()
		return fmt.Errorf("read the cgroup of the peer %d: %w", pid, err)
	}
	if !bytes.Equal(mine, theirs) {
		closeFD()
		return fmt.Errorf("%w: the process %d that answers at the handoff socket is not in this container", errNotReady, pid)
	}
	got, err := os.ReadFile(readyFile)
	if err != nil || strings.TrimSpace(string(got)) != strconv.Itoa(pid) {
		closeFD()
		return fmt.Errorf("%w: the process %d has not reached its ready point", errNotReady, pid)
	}
	proof := store.ProveOwnerOf(cacheDir, pid, pidfd)
	if proof == nil {
		return fmt.Errorf("%w: the process %d of this container does not hold the node cache: not promoted", errNotReady, pid)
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
		return 0, -1, fmt.Errorf("%w: no takeover server answers at the handoff socket: %w", errNotReady, err)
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

// runCSILive is the liveness probe, and it is off unless the chart turns it on. A liveness kill ends every mount of the
// node, so it fails only for one confirmed state: the plugin process of this container, found by its binary, its
// cgroup and its argument, is stopped by a signal in every thread (state T). A debugger stop (t), a second candidate,
// an unreadable entry or any other doubt passes. Kubelet counts an exec that times out or cannot start as a failure
// too, which this command cannot prevent.
func runCSILive(context.Context, []string) error {
	return csiLive("/proc")
}

func csiLive(proc string) error {
	mine, err := os.ReadFile(filepath.Join(proc, "self", "cgroup"))
	if err != nil {
		return nil
	}
	exe, err := os.Readlink(filepath.Join(proc, "self", "exe"))
	if err != nil {
		return nil
	}
	ents, err := os.ReadDir(proc)
	if err != nil {
		return nil
	}
	self := strconv.Itoa(os.Getpid())
	var found []string
	for _, e := range ents {
		pid := e.Name()
		if pid == self || pid == "" || pid[0] < '0' || pid[0] > '9' {
			continue
		}
		dir := filepath.Join(proc, pid)
		cg, err := os.ReadFile(filepath.Join(dir, "cgroup"))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil
		}
		if !bytes.Equal(cg, mine) {
			continue
		}
		got, err := os.Readlink(filepath.Join(dir, "exe"))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil
		}
		if got != exe {
			continue
		}
		cmd, err := os.ReadFile(filepath.Join(dir, "cmdline"))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil
		}
		args := bytes.Split(bytes.TrimRight(cmd, "\x00"), []byte{0})
		if len(args) < 2 || string(args[1]) != "csi" {
			continue
		}
		found = append(found, pid)
	}
	if len(found) != 1 {
		return nil
	}
	tasks, err := os.ReadDir(filepath.Join(proc, found[0], "task"))
	if err != nil || len(tasks) == 0 {
		return nil
	}
	for _, t := range tasks {
		stat, err := os.ReadFile(filepath.Join(proc, found[0], "task", t.Name(), "stat"))
		if err != nil {
			return nil
		}
		i := bytes.LastIndexByte(stat, ')')
		if i < 0 || i+2 >= len(stat) || stat[i+2] != 'T' {
			return nil
		}
	}
	return fmt.Errorf("the plugin process %s is stopped", found[0])
}
