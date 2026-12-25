//go:build linux

package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/store"
)

func init() {
	probeCommands["csi-ready"] = runCSIReady
	probeCommands["csi-live"] = runCSILive
}

var errNotReady = errors.New("not ready")

// The roles of a plugin that is ready.
const (
	roleServing = "serving"
	roleStandby = "standby"
)

// writeReadyFile records the process id of the plugin and its role at its ready point. It lies in the file system of the
// container, which a new container starts with empty, so no state of an earlier plugin can pass for this one.
func writeReadyFile(path, role string) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".motte-vfsd-ready-*")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(f, os.Getpid(), role)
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

// runCSIReady is the readiness probe of the plugin pod: the plugin of this container serves the node, or it stands by for
// it. Whether another plugin can take the node over is no part of that answer: csi-status says it.
func runCSIReady(_ context.Context, args []string) error {
	fl := flag.NewFlagSet("csi-ready", flag.ExitOnError)
	_ = fl.String("handoff-socket", "", "ignored: the probe asks no socket, because a plugin that is slow still serves its mounts")
	state := fl.String("state", "", "state directory of the plugin")
	ready := fl.String("ready-file", "", "file that the plugin writes at its ready point")
	_ = fl.Parse(args)
	if *state == "" || *ready == "" {
		return errors.New("-state and -ready-file are required")
	}
	return csiReady(filepath.Join(*state, "cache"), *ready, "/proc")
}

// csiReady passes for a standby, and for a plugin that serves only when it holds the exclusive lock of the node cache.
func csiReady(cacheDir, readyFile, proc string) error {
	pid, pidfd, role, err := ownPlugin(readyFile, proc)
	if err != nil {
		return err
	}
	if role == roleStandby {
		return unix.Close(pidfd)
	}
	proof := store.ProveOwnerOf(cacheDir, pid, pidfd)
	if proof == nil {
		return fmt.Errorf("%w: the process %d of this container does not hold the node cache: not promoted", errNotReady, pid)
	}
	proof.Close()
	return nil
}

// ownPlugin returns the plugin of this container and its role, from the ready file. The caller owns pidfd.
func ownPlugin(readyFile, proc string) (pid, pidfd int, role string, err error) {
	got, err := os.ReadFile(readyFile)
	if err != nil {
		return 0, -1, "", fmt.Errorf("%w: the plugin has not reached its ready point: %w", errNotReady, err)
	}
	if n, err := fmt.Sscan(string(got), &pid, &role); n != 2 || pid <= 0 {
		return 0, -1, "", fmt.Errorf("%w: the ready file holds %q, no process id and role: %w", errNotReady, got, err)
	}
	if pidfd, err = unix.PidfdOpen(pid, 0); err != nil {
		return 0, -1, "", fmt.Errorf("%w: the process %d of the ready file is gone: %w", errNotReady, pid, err)
	}
	mine, err := os.ReadFile(filepath.Join(proc, "self", "cgroup"))
	if err == nil {
		var theirs []byte
		if theirs, err = os.ReadFile(filepath.Join(proc, strconv.Itoa(pid), "cgroup")); err == nil && !bytes.Equal(mine, theirs) {
			err = fmt.Errorf("%w: the process %d of the ready file is not in this container", errNotReady, pid)
		}
	}
	if err != nil {
		_ = unix.Close(pidfd)
		return 0, -1, "", fmt.Errorf("compare the cgroups of the probe and of the process %d: %w", pid, err)
	}
	return pid, pidfd, role, nil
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
