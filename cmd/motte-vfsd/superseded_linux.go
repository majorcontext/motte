//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"go.majorcontext.com/motte/internal/vfs/eintr"
)

const (
	supersededName = "superseded-pod"
	podUIDEnv      = "MOTTE_POD_UID"
	maxMarker      = 256
	freeCheckEvery = 30 * time.Second
)

var bootIDPath = "/proc/sys/kernel/random/boot_id"

func identityOf(uid, boot string) string { return uid + " " + boot }

// podIdentity names this pod and this boot of the node. A restart of the container keeps both, and a new pod or a
// reboot of the node changes one of them, so a marker of an earlier life never blocks a start.
func podIdentity(uid string) (string, error) {
	if uid == "" {
		return "", fmt.Errorf("-takeover needs the environment variable %s, the UID of the pod: a restart of the container of a pod that was taken over must not take the node back", podUIDEnv)
	}
	boot, err := os.ReadFile(bootIDPath)
	if err != nil {
		return "", err
	}
	return identityOf(uid, strings.TrimSpace(string(boot))), nil
}

// markSuperseded records, before GO, that the plugin of this pod is about to be taken over. The kubelet restarts the
// container of the pod after the old process exits while the pod exists, and the restarted process would follow the
// plugin that took over and take the node back. The write is a temporary file in the state directory and a rename.
func markSuperseded(state, ident string) error {
	tmp, err := os.CreateTemp(state, ".superseded-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.WriteString(ident)
	if err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), filepath.Join(state, supersededName))
}

// readMarker reads the marker without following a link, and only a regular file of at most maxMarker bytes. A marker of
// another kind is no marker: the state directory has to be trusted, and what is not a marker is logged and ignored.
func readMarker(state string) (string, bool) {
	path := filepath.Join(state, supersededName)
	fd, err := eintr.Value(func() (int, error) {
		return unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	})
	if err != nil {
		if !errors.Is(err, unix.ENOENT) {
			logger.Warn("the marker of a takeover is ignored", "marker", path, "error", err.Error())
		}
		return "", false
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()
	fi, err := f.Stat()
	if err != nil || !fi.Mode().IsRegular() || fi.Size() > maxMarker {
		logger.Warn("the marker of a takeover is ignored: it is no small regular file", "marker", path)
		return "", false
	}
	b := make([]byte, maxMarker)
	n, _ := f.Read(b)
	return strings.TrimSpace(string(b[:n])), true
}

func isSuperseded(state, ident string) bool {
	got, ok := readMarker(state)
	return ok && ident != "" && got == ident
}

func unmarkSuperseded(state, ident string) {
	if isSuperseded(state, ident) {
		_ = os.Remove(filepath.Join(state, supersededName))
	}
}

// idleWhileSuperseded holds a restarted process of a superseded pod until ctx ends, so the process holds no node resource
// and does not follow the plugin that took over. Without -takeover it reads nothing. When no plugin serves the node any
// more (the successor died), it removes the marker and ends with an error, so the next restart starts cold.
func idleWhileSuperseded(ctx context.Context, takeover bool, state, ident string, free func() (bool, error), every time.Duration) (bool, error) {
	if !takeover || !isSuperseded(state, ident) {
		return false, nil
	}
	logger.Info("the plugin of this pod was taken over, so this restart holds nothing and waits for SIGTERM", "marker", filepath.Join(state, supersededName))
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return true, nil
		case <-tick.C:
			if ok, err := free(); err == nil && ok {
				unmarkSuperseded(state, ident)
				logger.Warn("no plugin serves the node any more, so the marker is removed and this restart ends for a cold start")
				return true, errors.New("the plugin that took the node over is gone")
			}
		}
	}
}
